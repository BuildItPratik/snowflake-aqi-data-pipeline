import sys
import json
import logging
from datetime import datetime
import os

import pytz
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from snowflake.snowpark import Session

logging.basicConfig(stream=sys.stdout, level=logging.INFO, format='%(levelname)s - %(message)s')

# ---------- Config (hardcoded) ----------
DATA_GOV_API_KEY = os.getenv("API_KEY")

SNOWFLAKE_ACCOUNT = os.getenv("ACCOUNT")
SNOWFLAKE_USER = os.getenv("USER")
SNOWFLAKE_PASSWORD = os.getenv("PASSWORD")
ROLE = os.getenv("ROLE")
DATABASE = os.getenv("DATABASE")
SCHEMA = os.getenv("SCHEMA")
WAREHOUSE = os.getenv("WAREHOUSE")

API_URL = 'https://api.data.gov.in/resource/3b01bcb8-0b14-4abf-b6f2-c1bfd384ba69'
PAGE_SIZE = 4000        # records per request
MAX_RECORDS = 4000      # total records you want

ist_timezone = pytz.timezone('Asia/Kolkata')
current_time_ist = datetime.now(ist_timezone)
timestamp = current_time_ist.strftime('%Y_%m_%d_%H_%M_%S')
today_string = current_time_ist.strftime('%Y_%m_%d')
file_name = f'air_quality_data_{timestamp}.json'


def snowpark_basic_auth() -> Session:
    connection_parameters = {
        "ACCOUNT": SNOWFLAKE_ACCOUNT,
        "USER": SNOWFLAKE_USER,
        "PASSWORD": SNOWFLAKE_PASSWORD,
        "ROLE": ROLE,
        "DATABASE": DATABASE,
        "SCHEMA": SCHEMA,
        "WAREHOUSE": WAREHOUSE,
    }
    return Session.builder.configs(connection_parameters).create()


def build_http_session() -> requests.Session:
    s = requests.Session()
    retry = Retry(
        total=5,
        backoff_factor=2,                       # waits 2s, 4s, 8s, ...
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        raise_on_status=False,
    )
    s.mount("https://", HTTPAdapter(max_retries=retry))
    s.headers.update({
        'accept': 'application/json',
        'User-Agent': 'PostmanRuntime/7.39.0',
        'Accept-Encoding': 'gzip, deflate, br',
        'Connection': 'keep-alive',
    })
    return s


def fetch_all_records(http: requests.Session) -> dict:
    all_records = []
    first_page = None
    offset = 0

    while offset < MAX_RECORDS:
        limit = min(PAGE_SIZE, MAX_RECORDS - offset)
        params = {'api-key': DATA_GOV_API_KEY, 'format': 'json', 'limit': limit, 'offset': offset}

        logging.info(f'Fetching offset={offset}, limit={limit}')
        resp = http.get(API_URL, params=params, timeout=60)

        if resp.status_code != 200:
            logging.error(f'Error: {resp.status_code} - {resp.text[:500]}')
            logging.error(f'Response headers: {dict(resp.headers)}')
            sys.exit(1)

        page = resp.json()
        records = page.get('records', [])
        if first_page is None:
            first_page = page

        all_records.extend(records)
        logging.info(f'Got {len(records)} records (total so far: {len(all_records)})')

        if len(records) < limit:   # last page reached
            break
        offset += limit

    first_page['records'] = all_records
    first_page['count'] = len(all_records)
    return first_page


def get_air_quality_data():
    sf_session = None
    try:
        http = build_http_session()
        json_data = fetch_all_records(http)

        logging.info('Writing JSON to local disk before moving to Snowflake stage')
        with open(file_name, 'w') as f:
            json.dump(json_data, f, indent=2)
        logging.info(f'File written: {file_name}')

        stg_location = f'@dev_db.stage_sch.raw_stg/india/{today_string}/'
        sf_session = snowpark_basic_auth()

        logging.info(f'Putting {file_name} to {stg_location}')
        sf_session.file.put(file_name, stg_location)   # auto-compresses to .gz

        lst_query = f'list {stg_location}{file_name}.gz'
        logging.info(f'Verifying with: {lst_query}')
        result_lst = sf_session.sql(lst_query).collect()
        logging.info(f'File placed in stage: {result_lst}')
        logging.info('The job completed successfully...')

        return json_data

    except Exception as e:
        logging.error(f'An error occurred: {e}')
        sys.exit(1)
    finally:
        if sf_session:
            sf_session.close()


if __name__ == '__main__':
    air_quality_data = get_air_quality_data()