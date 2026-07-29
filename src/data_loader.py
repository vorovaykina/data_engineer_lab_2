import requests
import time
import logging
from datetime import datetime
import clickhouse_connect
import json

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('logs/data_loader.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

class DataLoader:
    def __init__(self):
        self.ch_client = clickhouse_connect.get_client(
            host='localhost',
            port=8123,
            username='admin',
            password='admin123'
        )
        self.base_url = "http://api.open-notify.org/astros.json"
        self.max_retries = 5
        self.initial_timeout = 1

    def create_tables(self):
        raw_table = """
        CREATE TABLE IF NOT EXISTS raw_astros (
            id UUID DEFAULT generateUUIDv4(),
            raw_data String,
            _loaded_at DateTime DEFAULT now(),
            _ingest_id String
        ) ENGINE = ReplacingMergeTree(_loaded_at)
        ORDER BY (id)
        """
        self.ch_client.command(raw_table)

        parsed_table = """
        CREATE TABLE IF NOT EXISTS parsed_people (
            craft String,
            name String,
            _inserted_at DateTime DEFAULT now()
        ) ENGINE = ReplacingMergeTree(_inserted_at)
        ORDER BY (craft, name)
        """
        self.ch_client.command(parsed_table)

        self.ch_client.command("DROP VIEW IF EXISTS mv_astros_parser")
        mv = """
        CREATE MATERIALIZED VIEW mv_astros_parser
        TO parsed_people
        AS
        SELECT 
            JSONExtractString(raw_data, 'craft') AS craft,
            JSONExtractString(raw_data, 'name') AS name,
            now() AS _inserted_at
        FROM raw_astros
        """
        self.ch_client.command(mv)
        logger.info("Tables and Materialized View created")

    def fetch_data_with_retry(self):
        timeout = self.initial_timeout

        for attempt in range(1, self.max_retries + 1):
            try:
                logger.info(f"Attempt {attempt} of {self.max_retries}")
                response = requests.get(self.base_url, timeout=10)

                if response.status_code == 429:
                    wait_time = timeout * (2 ** (attempt - 1))
                    logger.warning(f"Rate limited (429). Waiting {wait_time} seconds")
                    time.sleep(wait_time)
                    continue

                if response.status_code == 200:
                    logger.info("Data fetched successfully")
                    return response.json()

                logger.error(f"Unexpected status: {response.status_code}")
                if attempt < self.max_retries:
                    time.sleep(timeout)
                    timeout *= 2

            except Exception as e:
                logger.error(f"Error: {e}")
                if attempt < self.max_retries:
                    wait_time = timeout * (2 ** (attempt - 1))
                    logger.info(f"Waiting {wait_time} seconds before retry")
                    time.sleep(wait_time)
                else:
                    raise Exception(f"All {self.max_retries} attempts failed. Error: {e}")

        raise Exception(f"Failed to fetch data after {self.max_retries} attempts")

    def insert_data(self, data):
        ingest_id = datetime.now().strftime('%Y%m%d_%H%M%S_%f')
        records = []

        for astronaut in data.get('people', []):
            records.append([
                json.dumps(astronaut),
                ingest_id
            ])

        if records:
            self.ch_client.insert(
                'raw_astros',
                records,
                column_names=['raw_data', '_ingest_id']
            )
            logger.info(f"Inserted {len(records)} records")

            self.ch_client.command('OPTIMIZE TABLE raw_astros')
            self.ch_client.command('OPTIMIZE TABLE parsed_people')

        return ingest_id

    def run(self):
        try:
            logger.info("Starting ETL process")
            self.create_tables()
            data = self.fetch_data_with_retry()
            if data:
                ingest_id = self.insert_data(data)
                logger.info(f"ETL completed successfully! Ingest ID: {ingest_id}")

                result = self.ch_client.query('SELECT * FROM parsed_people')
                logger.info(f"Loaded {len(result.result_rows)} records")
                for row in result.result_rows:
                    logger.info(f"  {row[0]} - {row[1]}")

        except Exception as e:
            logger.error(f"ETL error: {e}")
            raise

if __name__ == "__main__":
    loader = DataLoader()
    loader.run()