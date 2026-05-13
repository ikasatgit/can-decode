import os
import asyncio
import struct
import logging
import json
from datetime import datetime
from clickhouse_driver import Client

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger("egts-adapter")

CH_HOST = os.environ.get("CLICKHOUSE_HOST", "clickhouse")
CH_PORT = int(os.environ.get("CLICKHOUSE_PORT", 9000))
CH_USER = os.environ.get("CLICKHOUSE_USER", "default")
CH_PASSWORD = os.environ.get("CLICKHOUSE_PASSWORD", "123")
CH_DB = os.environ.get("CLICKHOUSE_DATABASE", "default")
EGTS_LISTEN = os.environ.get("EGTS_LISTEN", "0.0.0.0:8090")

ch_client = Client(host=CH_HOST, port=CH_PORT, user=CH_USER, password=CH_PASSWORD, database=CH_DB)


# Статические заголовки EGTS (минимальный разбор)
# Формат транспортного уровня: [PRV(1)][SKID(2)][PREFIX(1)][ROUTE(1)][HL(2)][FDL(2)][HDE(1)][FDE(1)][PA(4)][TTL(1)][SFDL...] + служебные данные
# Здесь для упрощения берём Peer Address (4 байта) как int = IMEI? В реальном EGTS Peer Address — это IP или идентификатор,
# но часто используют IMEI в дополнительных записях. Для теста предположим, что Peer Address содержит device id как целое.
# Если нужен IMEI из пакета аутентификации, потребуется полный парсинг Service Frame Data. Мы пока просто возьмём PA как device_id.

def ensure_table(device_id: str):
    table_name = f"tbl_{device_id.replace('-', '_').replace('.', '_')}"
    ch_client.execute(f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            timestamp DateTime,
            raw_packet String,
            parsed String
        ) ENGINE = MergeTree()
        ORDER BY timestamp
    """)
    return table_name


async def handle_egts_connection(reader, writer):
    addr = writer.get_extra_info('peername')
    logger.info(f"Новое подключение от {addr}")
    try:
        while True:
            # Читаем заголовок транспортного уровня (16 байт фиксированной части + возможно доп. заголовки)
            # Сначала читаем первые 16 байт, но HL (header length) сообщает полный размер заголовка.
            raw_header = await reader.readexactly(1)  # PRV
            (prv,) = struct.unpack('B', raw_header)
            # SKID
            skid = await reader.readexactly(2)
            # PREFIX
            prefix = await reader.readexactly(1)
            # ROUTE
            route = await reader.readexactly(1)
            # HL (2 байта)
            hl_data = await reader.readexactly(2)
            hl = struct.unpack('<H', hl_data)[0]
            # FDL (2 байта)
            fdl_data = await reader.readexactly(2)
            fdl = struct.unpack('<H', fdl_data)[0]
            # HDE
            hde = await reader.readexactly(1)
            # FDE
            fde = await reader.readexactly(1)
            # PA (4 байта) - Peer Address
            pa_data = await reader.readexactly(4)
            pa = struct.unpack('<I', pa_data)[0]  # 32-bit unsigned
            # TTL
            ttl = await reader.readexactly(1)
            # Остаток заголовка, если HL > 16
            if hl > 16:
                optional_header = await reader.readexactly(hl - 16)
            # Теперь читаем тело фрейма (Service Frame Data) длиной FDL байт
            if fdl > 0:
                frame_data = await reader.readexactly(fdl)
            else:
                frame_data = b''

            # Собираем весь пакет для логирования
            # (в реальном коде парсим service frame data для извлечения нужных данных)
            raw_hex = raw_header + skid + prefix + route + hl_data + fdl_data + hde + fde + pa_data + ttl
            if hl > 16:
                raw_hex += optional_header
            raw_hex += frame_data
            raw_hex_str = raw_hex.hex()

            device_id = str(pa)  # временно используем PA как идентификатор
            table_name = ensure_table(device_id)

            # Пока сохраняем весь пакет как есть и пустой parsed (заглушка)
            parsed_json = json.dumps({"peer_address": pa, "packet_length": len(raw_hex)})
            ch_client.execute(
                f"INSERT INTO {table_name} (timestamp, raw_packet, parsed) VALUES",
                [(datetime.now(), raw_hex_str, parsed_json)]
            )
            logger.info(f"Сохранён пакет в {table_name} (PA={pa})")

            # Отправляем подтверждение (EGTS ACK) – минимальный ответ
            # Формат подтверждения: PRV=1, SKID=0, PREFIX=0, ROUTE=1 (от получателя к отправителю), HL=8, FDL=0 и т.д.
            # Упрощённый ACK
            ack = struct.pack('<B H B B H H B B I B',
                              1,  # PRV
                              0,  # SKID
                              0,  # PREFIX
                              1,  # ROUTE (1 – от получателя к отправителю)
                              8,  # HL = 8 (минимальный заголовок ответа)
                              0,  # FDL = 0 (нет данных)
                              0,  # HDE
                              0,  # FDE
                              pa,  # Peer Address (копируем)
                              255)  # TTL
            writer.write(ack)
            await writer.drain()

    except asyncio.IncompleteReadError:
        logger.info("Клиент отключился")
    except Exception as e:
        logger.error(f"Ошибка: {e}")
    finally:
        writer.close()
        await writer.wait_closed()


async def main():
    host, port = EGTS_LISTEN.split(':')
    port = int(port)
    server = await asyncio.start_server(handle_egts_connection, host, port)
    logger.info(f"EGTS сервер запущен на {host}:{port}")
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())