from __future__ import annotations

# Standard library
import csv
import json
import os
import re
import sys
import logging
import tempfile
from base64 import b64encode
from datetime import datetime, timedelta, timezone
from gzip import GzipFile
from io import TextIOWrapper
from urllib.parse import urlencode
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from threading import Lock

# Third-party libs
from dotenv import load_dotenv
import jwt
from xlsxwriter import Workbook
from xlsxwriter.worksheet import Format
import requests
from requests.adapters import HTTPAdapter
try:
  from urllib3.util.retry import Retry
except ImportError:
  from requests.packages.urllib3.util.retry import Retry
import time

# Constants
MAX_WORKERS=8 # number of threads
MAX_RETRIES=3
RETRY_BACKOFF=1.5
CHUNK_READ_TIMEOUT=180  # seconds for reading a chunk
CONNECT_TIMEOUT=30      # seconds for establishing connection
VERSION='1.0.0'

PARTITIONED = 'partitioned'
NON_PARTITIONED = 'nonPartitioned'

EXCEL_NUM = 'excel_num'
EXCEL_TXT = 'excel_txt'

CTRL_A = '\x01'
CTRL_B = '\x02'
CTRL_C = '\x03'
CTRL_D = '\x04'
CTRL_E = '\x05'
CTRL_F = '\x06'

logger = logging.getLogger(__name__)
logging.basicConfig(
  level=logging.INFO,
  format='%(asctime)s %(levelname)s %(message)s',
  datefmt='%Y-%m-%dT%H:%M:%S'
)

# Helper functions:

def safe_name(name: str) -> str:
  name = name.strip().strip("'").upper()
  name = re.sub(r'[:\\/\?\*\[\]]', '_', name)
  return name[:31]

def is_blank(raw: str | None) -> bool:
  if raw is None:
    return True
  return raw.strip() == ''

def str_value(raw: str) -> str | None:
  if is_blank(raw):
    return None
  return raw.strip()

def int_value(raw: str) -> int | str | None:
  if is_blank(raw):
    return None
  try:
    return int(raw)
  except (ValueError, TypeError):
    return raw.strip()

# parsers for complex types:

def value_array(raw: str, value_separator: str, value_function) -> list | None:
  if is_blank(raw):
    return None
  data = []
  for value in raw.split(value_separator):
    if not value:
      continue
    data.append(value_function(value))
  return data

def value_map(raw: str, item_separator: str, value_separator: str, value_function):
  if is_blank(raw):
    return None
  data = {}
  for item in raw.split(item_separator):
    if not item:
      continue
    name, sep, value = item.strip().partition(value_separator)
    data[name.strip()] = value_function(value)
  return data

def map_array(raw: str, value_function) -> list | None:
  if is_blank(raw):
    return []
  data = []
  for item in raw.split(CTRL_C):
    if not item:
      continue
    data.append(value_map(item, CTRL_E, CTRL_F, value_function))
  return data

def nested_map(raw: str, item_separator: str, value_function) -> list | None:
  if is_blank(raw):
    return None
  data = []
  for item in raw.split(item_separator):
    if not item:
      continue
    name, sep, value = item.strip().partition(CTRL_D)
    data.append({ name.strip(): value_map(value, CTRL_E, CTRL_F, value_function)})
  return data

def as_json(data) -> str | None:
  if data is None:
    return None
  return(json.dumps(data, ensure_ascii=False, separators=(",", ":")))

# array<string>
def str_array_json(raw: str) -> str | None:
  separator = ','
  if not separator in raw:
    return raw.strip()
  return as_json(value_array(raw, separator, str_value))

# map<string,string>
def str_map_json(raw: str) -> str | None:
  item_separator = CTRL_C
  value_separator = CTRL_B
  if not item_separator in raw and not value_separator in raw:
    return raw.strip()
  return as_json(value_map(raw, item_separator, value_separator, str_value))

# map<string,bigint>
def int_map_json(raw: str) -> str | None:
  item_separator = CTRL_C
  value_separator = CTRL_B
  if not item_separator in raw and not value_separator in raw:
    return raw.strip()
  return as_json(value_map(raw, item_separator, value_separator, int_value))

# array<map<string,bigint>>
def int_map_array_json(raw: str) -> str | None:
  return as_json(map_array(raw, int_value))

# array<map<string,map<string,bigint>>>
def int_nested_map_json(raw: str) -> str | None:
  if CTRL_C in raw or CTRL_D in raw:
    return as_json(nested_map(raw, CTRL_C, int_value))
  return raw.strip()

# array<map<string, map<string,string>>>
def str_nested_map_json(raw: str) -> str | None:
  if CTRL_B in raw or CTRL_D in raw:
    return as_json(nested_map(raw, CTRL_B, str_value))
  return raw.strip()

# Excel helper classes

class TableSheet():
  def __init__(self, workbook: Workbook, excel_lock: Lock, table_name:str, table_schema: list, max_rows: int, header_fmt:Format, text_fmt:Format, number_fmt:Format):
    self.excel_lock = excel_lock
    self.table_name = table_name
    self.table_schema = table_schema
    self.max_rows = max_rows
    self.header_fmt = header_fmt    
    self.text_fmt = text_fmt
    self.number_fmt = number_fmt
    self.row_count = 0
    self.sheet_name = safe_name(table_name)
    column_names = [ column['column_name'] for column in table_schema ]
    self.column_size = [len(name) for name in column_names]
    with self.excel_lock:
      self.worksheet = workbook.add_worksheet(self.sheet_name)
      self.worksheet.write_row(0, 0, column_names)
    self.row_limit_reached = False
    self.parsers = [column['parser'] for column in table_schema]

  def parse_raw(self, raw: str, col_number: int):
    if col_number >= len(self.table_schema):
      return None
    if is_blank(raw):
      return None
    try:
      parser = self.parsers[col_number]
      return parser(raw)
    except (ValueError, TypeError):
      return raw

  def write_cell(self, row_number:int, col_number:int, value):
    if col_number >= len(self.table_schema):
      return
    if isinstance(value, str):
      self.worksheet.write_string(row_number, col_number, value)
      size = len(value)
    elif isinstance(value, (int, float)):
      self.worksheet.write_number(row_number, col_number, value)
      size = len(format(value, 'g'))
    else:
      self.worksheet.write_blank(row_number, col_number, None)
      size = 0
    # track column width
    if size > self.column_size[col_number]:
      self.column_size[col_number] = size

  def add_data_row(self, data_row: list[str]):
    if self.row_limit_reached:
      return

    if self.row_count >= self.max_rows:
      logger.warning('Row limit %d reached for table %s, skipping remaining records', self.max_rows, self.table_name)
      self.row_limit_reached = True
      return

    # add data row to sheet
    row_number = self.row_count + 1
    parsed = [ self.parse_raw(raw, col_number) for col_number, raw in enumerate(data_row) ] 
    with self.excel_lock:
      for col_number, value in enumerate(parsed):
        self.write_cell(row_number, col_number, value)
    self.row_count = row_number

  def format_columns(self):
    for col_number, column in enumerate(self.table_schema):
      width = 0.92*self.column_size[col_number]
      width = min(width, 120)
      width = max(12, width)
      if column['excel_type'] == EXCEL_TXT:
        self.worksheet.set_column(col_number, col_number, width, self.text_fmt)
      if column['excel_type'] == EXCEL_NUM:
        self.worksheet.set_column(col_number, col_number, width, self.number_fmt)
    self.worksheet.set_row(0, cell_format=self.header_fmt)
    self.worksheet.freeze_panes(1, 0)

class UDMWorkbook():
  def __init__(self, path: Path, data_label: str, max_rows: int):
    self.workbook = Workbook(path, {'strings_to_numbers': False})
    self.data_label = data_label
    self.max_rows = max_rows
    self.header_fmt = self.workbook.add_format({'bold': True, 'num_format': '@'})
    self.std_fmt = self.workbook.add_format({'num_format': '@'})
    self.text_fmt = self.workbook.add_format({'font_name': 'Consolas', 'font_size': 9, 'num_format': '@'})
    self.number_fmt = self.workbook.add_format({'font_name': 'Consolas', 'font_size': 9})
    self.summary_worksheet = self.workbook.add_worksheet('Summary')
    self.table_sheets: dict[str, TableSheet] = {}
    self.table_names: list[str] = []
    self.excel_lock = Lock()

  def add_table_sheets(self, table_jobs: list[dict], schema: dict[list]):
    table_jobs_by_name = table_jobs.copy()
    table_jobs_by_name.sort(key=lambda table_job: table_job['table_name'])
    for table_job in table_jobs_by_name:
      table_name = table_job['table_name']
      table_schema = schema[table_name]
      table_sheet = TableSheet(
        self.workbook,
        self.excel_lock,
        table_name, 
        table_schema, 
        self.max_rows,
        self.header_fmt,
        self.text_fmt,
        self.number_fmt
      )
      self.table_sheets[table_name] = table_sheet
      self.table_names.append(table_name)

  def create_summary(self, context: dict, udm_type: str):
    worksheet = self.summary_worksheet

    worksheet.write(0, 0, 'Tenant ID', self.header_fmt)
    worksheet.write(0, 1, context['tenant_id'], self.std_fmt)
    worksheet.write(1, 0, 'Content', self.header_fmt)
    worksheet.write(1, 1, self.data_label, self.std_fmt)
    worksheet.write(2, 0, 'Schema version', self.header_fmt)
    worksheet.write(2, 1, context['schema_version'], self.std_fmt)
    worksheet.write(3, 0, 'Categories', self.header_fmt)
    worksheet.write(3, 1, context['category'], self.std_fmt)
    worksheet.write(4, 0, 'Generated', self.header_fmt)
    worksheet.write(4, 1, context['generated'], self.std_fmt)
    row_number = 6

    if udm_type==PARTITIONED:
      worksheet.write(5, 0, 'Data range start', self.header_fmt)
      worksheet.write(5, 1, context['start_timestamp'], self.std_fmt)
      worksheet.write(6, 0, 'Data range end', self.header_fmt)
      worksheet.write(6, 1, context['end_timestamp'], self.std_fmt)
      row_number = row_number + 2

    # Tables
    worksheet.write(row_number, 0, 'Table', self.header_fmt)
    worksheet.write(row_number, 1, 'Rows', self.header_fmt)
    for table_name in self.table_names:
      row_number = row_number + 1
      table_sheet = self.table_sheets[table_name]
      worksheet.write_url(row_number, 0, f"internal:'{table_sheet.sheet_name}'!A1", string=table_name)
      worksheet.write(row_number, 1, table_sheet.row_count)
    worksheet.set_column(0, 0, width=26)
    worksheet.set_column(1, 1, width=16)


# Helper functions

def check_response(r: requests.Response):
  if r.ok:
    return
  try:
    body = r.json()
    message = body.get('message') or body.get('error') or r.text
  except ValueError:
    message = r.text.strip()
  error = f'HTTP {r.status_code} from {r.request.method} {r.url.split("?")[0]}: {message}'
  if r.status_code in (401, 403) or (r.status_code == 400 and 'JWT' in str(message)):
    error += '\nCheck CI360_TENANT_ID, CI360_CLIENT_SECRET and CI360_GATEWAY_HOST in .env'
  raise RuntimeError(error)

def create_session_with_retries(max_workers: int = MAX_WORKERS) -> requests.Session:
  session = requests.Session()

  retry_strategy = Retry(
    total=MAX_RETRIES,
    backoff_factor=RETRY_BACKOFF,
    status_forcelist=[429, 500, 502, 503, 504],
    allowed_methods=['GET', 'POST', 'PUT']
  )

  adapter = HTTPAdapter(
    max_retries=retry_strategy,
    pool_connections=max_workers,
    pool_maxsize=max_workers,
    pool_block=False
  )

  session.mount('https://', adapter)
  session.mount('http://', adapter)

  return session

def require_env(name: str) -> str:
  value = os.getenv(name)
  if not value:
    logger.error('Missing required environment variable: %s', name)
    raise RuntimeError(f'Missing required environment variable: {name}')
  return value

def env_datetime(key: str, default:datetime) -> datetime:
  value = os.getenv(key)
  if not value:
    return default
  dttm = datetime.fromisoformat(value.replace('Z', '+00:00'))
  if dttm.tzinfo:
    return dttm
  else:
    return dttm.replace(tzinfo=timezone.utc)

def get_max_rows(default:int) -> int:
  value = os.getenv('MAX_ROWS')
  try:
    max_rows = int(value)
    if 0 < max_rows and max_rows <= default:
      return max_rows
  except (ValueError, TypeError):
    pass
  logger.warning('Max_rows defaulting to %d', default)
  return default

def iso_timestamp(dttm: datetime) -> str:
  return dttm.isoformat(timespec='milliseconds').replace('+00:00', 'Z')

def check_download_flag(key: str) -> bool:
  download_flag = os.getenv(key, 'True').strip().upper()
  if download_flag in ('FALSE', 'NO', '0'):
    return False
  else:
    return True

# Check env variables and prepare sessions for HTTP download

def create_context() -> dict:
  load_dotenv('.env')
  logger.info('CI360 UDM Excel Downloader version: %s', VERSION)

  tenant_id = require_env('CI360_TENANT_ID')
  client_secret = require_env('CI360_CLIENT_SECRET')
  if '*' in tenant_id or '*' in client_secret:
    raise RuntimeError('Please edit .env and enter your tenant ID and client secret')
  gateway_host = require_env('CI360_GATEWAY_HOST')
  schema_version = int(require_env('SCHEMA_VERSION'))
  category = require_env('CATEGORY')

  # current timestamp
  now_dttm = datetime.now(tz=timezone.utc)
  timestamp = now_dttm.strftime('%Y%m%d-%H%M')

  # start_dttm and end_dttm
  utc_midnight = datetime.combine(now_dttm.date(), datetime.min.time(), tzinfo=timezone.utc)
  start_dttm_env = env_datetime('START_TIMESTAMP', utc_midnight)
  end_dttm_env = env_datetime('END_TIMESTAMP', utc_midnight)
  start_dttm = min(start_dttm_env, end_dttm_env)
  end_dttm = max(start_dttm_env, end_dttm_env)
  if end_dttm == start_dttm:
    end_dttm = start_dttm + timedelta(days=1)
  start_timestamp = iso_timestamp(start_dttm)
  end_timestamp = iso_timestamp(end_dttm)

  max_rows = get_max_rows(1_048_575)  # Excel limit 1,048,576 rows incl. header
  partitioned_flag = check_download_flag('DOWNLOAD_PARTITIONED')
  non_partitioned_flag = check_download_flag('DOWNLOAD_NON_PARTITIONED')

  # Create ci360 API token
  b64_secret = b64encode(bytes(client_secret, encoding='utf8'))
  access_token = jwt.encode({'clientID': tenant_id}, b64_secret, algorithm='HS256')

  # ci 360 gateway session with retry logic
  ci360_session = create_session_with_retries()
  ci360_session.headers.update({ 
    'Content-Type': 'application/json', 
    'Authorization': f'Bearer {access_token}'
  })

  # s3 session with retry logic
  s3_session = create_session_with_retries()

  logger.info('Gateway: %s', gateway_host)
  logger.info('UDM schema version: %d', schema_version) 
  logger.info('UDM Category: %s', category)
  logger.info('Max rows per table: %d', max_rows)

  return {
    's3_session': s3_session,
    'ci360_session': ci360_session,
    'gateway_host': gateway_host,
    'tenant_id': tenant_id,
    'category': category,
    'schema_version': schema_version,
    'start_timestamp': start_timestamp,
    'end_timestamp': end_timestamp,
    'timestamp': timestamp,
    'generated': iso_timestamp(now_dttm),
    'partitioned_flag': partitioned_flag,
    'non_partitioned_flag': non_partitioned_flag,
    'max_rows': max_rows
  }

# loop pages from ci360 discover service and collect download urls

def fetch_download_items(context: dict, endpoint: str, parameters: dict) -> tuple[str, list[dict]]:
  session = context['ci360_session']
  gateway_host = context['gateway_host']
  next_href = f'{endpoint}?{urlencode(parameters)}'

  logger.info('Fetching S3 urls')
  download_items = []
  while next_href:
    url = f'https://{gateway_host}{next_href}'
    r = session.get(url, timeout=(CONNECT_TIMEOUT, 120))
    check_response(r)
    data = r.json()

    next_href = next((link['href'] for link in data['links'] if link['rel'] == 'next'), None)
    schema_url = None
    for item in data['items']:
      start_dttm = item.get('dataRangeStartTimeStamp', '')
      end_dttm = item.get('dataRangeEndTimeStamp', '')
      if schema_url is None:
        schema_url = item['schemaUrl']
      for entity in item['entities']:
        table_name = entity['entityName'].lower()
        for detail in entity['dataUrlDetails']:
          download_items.append({
            'table_name': table_name,
            'start_dttm': start_dttm,
            'end_dttm': end_dttm,
            'url': detail['url'],
          })
  logger.info(f'Fetched %d urls for download', len(download_items))
  return schema_url, download_items

# Regroup download items by table (job = list of data urls)

def create_table_jobs(download_items: list[dict], schema: dict[dict]) -> list[dict]:
  # group items by table
  items_by_table = {}
  for item in download_items:
    table_name = item['table_name']
    if table_name not in items_by_table:
      items_by_table[table_name] = []
    items_by_table[table_name].append(item)

  # Collect table jobs
  table_jobs = []
  for table_name, items in items_by_table.items():
    # sort items by start_dttm and url
    items.sort(key=lambda item: (item['start_dttm'], item['url']))
    data_urls = [ item['url'] for item in items ]
    table_jobs.append({
      'table_name': table_name,
      'table_schema': schema[table_name],
      'data_urls': data_urls
    })
  return table_jobs

# Determine excel type and parser based on column_type in schema 
def map_column_type(column: dict[str, str]):
  column_type = column['column_type'].lower().strip().replace(' ', '')

  if column_type in ('int', 'bigint'):
    return EXCEL_NUM, int
  if column_type.startswith('decimal'):
    return EXCEL_NUM, float

  if column_type == 'string':
    return EXCEL_TXT, str
  if column_type.startswith('char'):
    return EXCEL_TXT, str
  if column_type.startswith('varchar'):
    return EXCEL_TXT, str
  if column_type.startswith('date'):
    return EXCEL_TXT, str
  if column_type.startswith('timestamp'):
    return EXCEL_TXT, str

  if column_type in ('array<map<string,bigint>>', 'array<map<string,int>>'):
    return EXCEL_TXT, int_map_array_json
  if column_type == 'array<map<string,map<string,string>>>':
    return EXCEL_TXT, str_nested_map_json
  if column_type in ('array<map<string,map<string,bigint>>>', 'array<map<string,map<string,int>>>'):
    return EXCEL_TXT, int_nested_map_json
  if column_type == 'array<string>':
    return EXCEL_TXT, str_array_json
  if column_type == 'map<string,string>':
    return EXCEL_TXT, str_map_json
  if column_type == 'map<string,bigint>':
    return EXCEL_TXT, int_map_json

  logger.warning('%s.%s: Unknown column type "%s". Treated as plain text.', column['table_name'], column['column_name'], column_type)
  return EXCEL_TXT, str

# Load and schema data, group by table, and assign excel type and parser

def load_schema(context: dict, schema_url: str) -> dict:
  # load raw schema
  session = context['s3_session']
  r = session.get(schema_url, timeout=(CONNECT_TIMEOUT, 120))
  check_response(r)
  schema_raw: dict = r.json()

  # refactor into schema by table
  schema = {}
  for column_raw in schema_raw:
    table_name = column_raw['table_name']
    if table_name in schema:
      table_schema = schema[table_name]
    else:
      table_schema = []
      schema[table_name] = table_schema

    excel_type, parser = map_column_type(column_raw)
    table_schema.append({
      'column_name': column_raw['column_name'],
      'column_sequence': column_raw['column_sequence'],
      'column_type': column_raw['column_type'],
      'excel_type': excel_type,
      'parser': parser
    })

  # Sort columns by sequence
  for table_schema in schema.values():
    table_schema.sort(key=lambda c: c['column_sequence'])

  return schema

# Downlolad one chunk of s3 data and add to excel sheet
def download_chunk(context:dict, data_url:str, table_sheet: TableSheet):
  if table_sheet.row_limit_reached:
    return
  s3_session = context['s3_session']

  retry_count = 0
  while retry_count <= MAX_RETRIES:
    try:
      with tempfile.SpooledTemporaryFile(max_size=64 * 1024 * 1024) as chunk_file:
        with s3_session.get(data_url, stream=True, timeout=(CONNECT_TIMEOUT, CHUNK_READ_TIMEOUT)) as r:
          check_response(r)
          for data_chunk in r.iter_content(chunk_size=1024 * 1024):
            if data_chunk:
              chunk_file.write(data_chunk)

        chunk_file.seek(0)
        with GzipFile(fileobj=chunk_file, mode='rb') as gz:
          text_stream = TextIOWrapper(gz, encoding='utf-8', newline='')
          reader = csv.reader(text_stream, delimiter=CTRL_A)
          for data_row in reader:
            table_sheet.add_data_row(data_row)
      return
    except (requests.ConnectionError, requests.Timeout) as e:
      retry_count += 1
      if retry_count > MAX_RETRIES:
        logger.error('Failed to download chunk after %d retries: %s', MAX_RETRIES, e)
        raise
      wait_time = RETRY_BACKOFF ** retry_count
      logger.warning('Connection error on chunk download (retry %d/%d, waiting %.1fs): %s',
                     retry_count, MAX_RETRIES, wait_time, str(e)[:100])
      time.sleep(wait_time)
    except Exception:
      raise

# Downlolad table into excel: Looping table job urls
def download_table(context: dict, excel: UDMWorkbook, table_job: dict):
  table_name = table_job['table_name']
  table_sheet = excel.table_sheets[table_name]
  for data_url in table_job['data_urls']:
    download_chunk(context, data_url, table_sheet)
  table_sheet.format_columns()
  logger.info('Downloaded %d rows into table %s', table_sheet.row_count, table_name)

def download_tables(context: dict, excel: UDMWorkbook, table_jobs: list[dict]):
  # Sort table_jobs by size(number of data urls). Largest first
  table_jobs_by_size = table_jobs.copy()
  table_jobs_by_size.sort(key=lambda table_job: len(table_job['data_urls']), reverse=True)
  with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
    futures = [ 
      pool.submit(download_table, context, excel, table_job) for table_job in table_jobs_by_size
    ]
    for future in futures:
      future.result()

  # for table_job in table_jobs:
  #   download_table(context, excel, table_job)


# Create excel workbook with "Partitioned data" or "Non partitioned data"
def download_snapshot(context: dict, udm_type: str):
  request_parameters = {
    'schemaVersion': context['schema_version'],
    'category': context['category']
  }
  timestamp = context['timestamp']
  if udm_type==PARTITIONED:
    data_label = 'Partitioned data'
    start_timestamp = context['start_timestamp']
    end_timestamp = context['end_timestamp']
    request_parameters['dataRangeStartTimeStamp'] = start_timestamp
    request_parameters['dataRangeEndTimeStamp'] = end_timestamp
    endpoint = '/marketingGateway/discoverService/dataDownload/eventData/detail/partitionedData'
    excel_path = Path(f'udm-{timestamp}-partitioned.xlsx')
    logger.info('Partitioned data start: %s', start_timestamp)
    logger.info('Partitioned data end: %s', end_timestamp)
  elif udm_type==NON_PARTITIONED:
    data_label = 'Non partitioned data'
    endpoint = '/marketingGateway/discoverService/dataDownload/eventData/detail/nonPartitionedData'
    excel_path = Path(f'udm-{timestamp}-non-partitioned.xlsx')
    logger.info('Non partitioned data')
  else:
    logger.error('Unknown type %s', udm_type)
    return

  try:
    excel = UDMWorkbook(excel_path, data_label, context['max_rows'])
    schema_url, download_items = fetch_download_items(context, endpoint, request_parameters)
    schema = load_schema(context, schema_url)
    table_jobs = create_table_jobs(download_items, schema)
    excel.add_table_sheets(table_jobs, schema)
    download_tables(context, excel, table_jobs)
    excel.create_summary(context, udm_type)
    excel.workbook.close()
    logger.info('Created %s', excel_path.resolve())
  except Exception:
    try:
      excel.workbook.close()
      excel_path.unlink(missing_ok=True)
    except Exception:
      pass
    raise

if __name__ == '__main__':
  try:
    context = create_context()
    if context['partitioned_flag']:
      download_snapshot(context, PARTITIONED)
    if context['non_partitioned_flag']:
      download_snapshot(context, NON_PARTITIONED)
  except (RuntimeError, requests.RequestException) as e:
    logger.error('%s', e)
    sys.exit(1)
  except Exception:
    logger.exception('Unexpected error')
    sys.exit(1)
