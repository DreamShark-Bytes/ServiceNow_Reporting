import sys
import os
import pytz
import math
import logging
from datetime import datetime
import boto3

from botocore.exceptions import ClientError
import requests
import pandas as pd
import json
import csv # used for reading csv file formats
import re

# \\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\////////////////////////////////////
# CONFIG VARIABLES
# ////////////////////////////////////\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\

# CORE FUNCTIONALITIES
RUNNING_LOCALLY = True # Allows you to run this code on your local laptop instead of AWS
SAVE_IN_TESTING_SUBFOLDER = False

# Possible Instances: prod, uat, sandbox
INSTANCE = 'prod'
TABLES_TO_PROCESS = [] # Empty means PULL ALL DEFINED TABLES

DAYSAGO_NEW_ROWS = 3
DAYSAGO_NEW_COLUMNS = 750

PULL_NEW_ROWS = True
PULL_NEW_COLUMNS = False
MASSAGE_CUMULATIVE_FILE = False # Incase the main file needs some massaging

S3_BUCKET_NAME = 'external'
S3_MID_PATH = 'source_system/snow_data'

# FILE PATHS ---------------------------------------------------------

SUB_PATH = 'test' if SAVE_IN_TESTING_SUBFOLDER else ''

if RUNNING_LOCALLY:
    LOCAL_DATA_DIR = os.path.join(os.path.dirname(__file__), 'local_data')
    os.makedirs(LOCAL_DATA_DIR, exist_ok=True)

    func_path_input_cumulative = lambda table_id: os.path.join(LOCAL_DATA_DIR, SUB_PATH, f'{table_id}.csv')
    func_path_output_cumulative = lambda table_id: os.path.join(LOCAL_DATA_DIR, SUB_PATH, f'{table_id}.csv')
    func_path_archive_api_newrows = lambda table_id, page='': os.path.join(LOCAL_DATA_DIR, SUB_PATH, f'{table_id}__FROM_API_new rows{"_" + page if page else ""}.csv')
    func_path_archive_api_newcols = lambda table_id, page='': os.path.join(LOCAL_DATA_DIR, SUB_PATH, f'{table_id}__FROM_API_new cols{"_" + page if page else ""}.csv')
    func_path_archive_cumulative_newrows = lambda table_id: os.path.join(LOCAL_DATA_DIR, SUB_PATH, f'{table_id}__BACKUP_before new rows.csv')
    func_path_archive_cumulative_newcols = lambda table_id: os.path.join(LOCAL_DATA_DIR, SUB_PATH, f'{table_id}__BACKUP_before new columns.csv')
    func_path_archive_cumulative_massaged = lambda table_id: os.path.join(LOCAL_DATA_DIR, SUB_PATH, f'{table_id}__BACKUP_before massage.csv')
    func_path_new_cols_onlynew = lambda table_id: os.path.join(LOCAL_DATA_DIR, SUB_PATH, f'{table_id}__newcol_onlynew.csv')
    func_path_new_cols_onlycumulative = lambda table_id: os.path.join(LOCAL_DATA_DIR, SUB_PATH, f'{table_id}__newcol_onlycumulative.csv')

else:

    func_subpath = lambda table_id: SUB_PATH + '/' if SUB_PATH else table_id + '/'

    func_path_input_cumulative = lambda table_id: f's3://{S3_BUCKET_NAME}/{S3_MID_PATH}/{func_subpath(table_id)}{table_id}.csv'
    func_path_output_cumulative = lambda table_id: f's3://{S3_BUCKET_NAME}/{S3_MID_PATH}/{func_subpath(table_id)}{table_id}.csv'
    func_path_archive_api_newrows = lambda table_id, page='': f's3://{S3_BUCKET_NAME}/{S3_MID_PATH}/{func_subpath(table_id)}{table_id}__FROM_API_new_rows{"_" + page if page else ""}.csv'
    func_path_archive_api_newcols = lambda table_id, page='': f's3://{S3_BUCKET_NAME}/{S3_MID_PATH}/{func_subpath(table_id)}{table_id}__FROM_API_new_cols{"_" + page if page else ""}.csv'
    func_path_archive_cumulative_newrows = lambda table_id: f's3://{S3_BUCKET_NAME}/{S3_MID_PATH}/{func_subpath(table_id)}{table_id}__BACKUP_before_new_rows.csv'
    func_path_archive_cumulative_newcols = lambda table_id: f's3://{S3_BUCKET_NAME}/{S3_MID_PATH}/{func_subpath(table_id)}{table_id}__BACKUP_before_new_columns.csv'
    func_path_archive_cumulative_massaged = lambda table_id: f's3://{S3_BUCKET_NAME}/{S3_MID_PATH}/{func_subpath(table_id)}{table_id}__BACKUP_before_massage.csv'
    func_path_new_cols_onlynew = lambda table_id: f's3://{S3_BUCKET_NAME}/{S3_MID_PATH}/{func_subpath(table_id)}{table_id}__newcol_onlynew.csv'
    func_path_new_cols_onlycumulative = lambda table_id: f's3://{S3_BUCKET_NAME}/{S3_MID_PATH}/{func_subpath(table_id)}{table_id}__newcol_onlycumulative.csv'

# SYSTEM VARIABLES -----------------------------------------------------------

LOG_PREFIX = "SNOWQS: "
os.environ['TZ'] = 'America/Chicago'
timezone = pytz.timezone('America/Chicago') # not used?

# \\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\////////////////////////////////////
#                               RUN PROGRAM
# ////////////////////////////////////\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\

# ----------------------------------------------------------------------------
# AWS GLUE IMPORTS (only when running in AWS)
# ----------------------------------------------------------------------------
if not RUNNING_LOCALLY:
    from awsglue.transforms import *
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext
    from awsglue.context import GlueContext
    from awsglue.job import Job

    ## @params: [JOB_NAME]
    args = getResolvedOptions(sys.argv, ['JOB_NAME'])

    # Create Spark context (the core Spark engine)
    sc = SparkContext()
    # Create Glue context (adds AWS Glue capabilities to Spark)
    glueContext = GlueContext(sc)
    spark = glueContext.spark_session

    # Initialize the Glue job for tracking and monitoring
    job = Job(glueContext)
    job.init(args['JOB_NAME'], args)

# ----------------------------------------------------------------------------
# LOGGING SETUP
# ----------------------------------------------------------------------------
def pad_logging(text=''):
    width = 100
    padding = (width - len(text)) // 2
    centered = '-' * padding + text + '-' * padding
    if len(centered) < width:
        centered += '-'
    return(centered)

# logger = glueContext.get_logger()
logger = logging.getLogger("GlueLogger")
logger.handlers.clear()
handler = logging.StreamHandler()
formatter = logging.Formatter('GlueLogger-%(levelname)s-%(message)s')
handler.setFormatter(formatter)

logger.addHandler(handler)
logger.setLevel(logging.INFO)

# Initialize the Glue job for tracking and monitoring
def my_log(text, level='INFO'):

    message_str = LOG_PREFIX + text
    if level=='ERROR': logger.error(message_str)
    elif level == 'DEBUG': logger.debug(message_str)
    elif level == 'WARNING': logger.warn(message_str)
    else: logger.info(message_str)

logger.info(LOG_PREFIX + "-"*30)
logger.info(LOG_PREFIX + "Starting process")

# \\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\////////////////////////////////////
#                               Get API Credentials
# ////////////////////////////////////\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\
def get_secret(secret_name, region_name="us-east-1"):
    # Create a Secrets Manager client
    session = boto3.session.Session()
    client = session.client(
        service_name='secretsmanager',
        region_name=region_name
    )

    try:
        get_secret_value_response = client.get_secret_value(
            SecretId=secret_name
        )
    except Exception as e:
        logger.error(LOG_PREFIX + f'An unexpected Error occurred: {e}')
        raise e
    else:
        # Parse the secret
        secret = get_secret_value_response['SecretString']
        return json.loads(secret)
    
def get_api_credentials(running_locally=False):
    if running_locally:
        # Load from local JSON file
        credentials_file = os.path.join(os.path.dirname(__file__), 'credentials.json')
        try:
            with open(credentials_file, 'r') as f:
                secret_data = json.load(f)
            logger.info(LOG_PREFIX + f"Loaded credentials from local file: {credentials_file}")
        except FileNotFoundError:
            logger.error(LOG_PREFIX + f"Credentials file not found: {credentials_file}")
            logger.error(LOG_PREFIX + f"Please create a credentials.json file with format: {{\"instances\": {{\"prod\": {{\"u\": \"username\", \"p\": \"password\"}}}}}}")
            raise
    else:
        # Usage in Glue job
        secret_name = "servicenow_api"
        secret_data = get_secret(secret_name)
    i = secret_data["instances"][INSTANCE]

    # Access individual values
    username = i['u']
    password = i['p']
    return (username, password)

# s3_client = boto3.client('s3')

# \\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\////////////////////////////////////
#                         SNOW Table pre-Configurations
# ////////////////////////////////////\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\
#for later add parametr to specify one table only
TABLE_CONFIGS=[
    {
        'table_id' : 'incident',
        #query = 'sys_updated_on>=2025-11-22'
        #GET JAVASCRIPT FOR PAST 8 DAYS
        'daysago_query_fields':'sys_updated_on',
        'additional_query' : '',
        # 'query' : f'sys_updated_onRELATIVEGT@dayofweek@ago@{DAYSAGO_NEW_ROWS}',
        #regex for getting the right fields, right order from SQL create table:
        #      Find: ^\s+['"]?([a-zA-Z\-_.]*).*
        #      Replace with: \t"$1",
        'id_fields': ['number'],
        'fields_new': [
            "sys_updated_on"
        ],
        'fields' : [
            "number",
            "opened_at",
            "resolved_at",
            "closed_at",
            "assignment_group",
            "assigned_to",
            "incident_state",
            "state",
            "priority",
            "contact_type",
            "cmdb_ci",
            "location",
            "parent_incident",
            "parent",
            "major_incident_state",
            "category",
            "subcategory",
            "sys_tags",
            "short_description",
            "description",
            "work_notes",
            "comments",
            "close_code",
            "close_notes",
            "sys_updated_on",
            "sys_id",                   # new - 3/02/2026
            "location.state",           # new - 2/11/2026
            "location.country",         # new - 2/11/2026
            "location.city",            # new - 2/11/2026
            "location.street",          # new - 2/11/2026
            "location.phone",           # new - 2/11/2026
            "sys_created_by",           # new - 2/11/2026
            "caller_id",                # new - 2/11/2026
            "opened_by",                # new - 2/11/2026
            "resolved_by",              # new - 2/11/2026
            "closed_by",                # new - 2/11/2026
            "reassignment_count",       # new - 2/11/2026
        ]
    },
    {
        'table_id' : 'incident_metric',
        'daysago_query_fields':'mi_sys_updated_on',
        'additional_query' : 
            'mi_definition.name=Assigned to Duration - Incident'+ #^ means AND, 
            '^OR'+'mi_definition.name=Assignment Group'+ #^OR means OR
            '^OR'+'mi_definition.name=Incident State Duration',
        'id_fields': ['inc_number', 'mi_definition', 'mi_value', 'mi_start'],
        'fields' : [
            "mi_sys_id", # unique ID of the metric record
            "inc_number",
            "mi_definition",
            "mi_value",
            "mi_field_value", # unique ID of the metric value that was recorded e.g. assignment group sys_id
            "mi_start",
            "mi_end",
            "mi_sys_update_on"
        ]
    },

    {   'table_id' : 'incident_task',
        'daysago_query_fields':'sys_updated_on',
        'additional_query' : '',
        'id_fields': ['number'],
        'fields_new':[
            'sys_id',                   # new - 3/01/2026
            'closed_by',                # new - 2/11/2026
            'opened_by',                # new - 2/11/2026
            'location.state',           # new - 2/11/2026
            'location.country',         # new - 2/11/2026
            'location.city',            # new - 2/11/2026
            'location.street',          # new - 2/11/2026
            'location.phone',           # new - 2/11/2026
        ],
        'fields' : [
            'number',
            'opened_at',
            'closed_at',
            'priority',
            'state',
            'incident',
            'assigned_to',
            'assignment_group',
            'cmdb_ci',
            'made_sla',
            'sys_tags',
            'location',
            'short_description',
            'description',
            'work_notes',
            'comments',
            'sys_updated_on',
            'sys_id',                         # new - 3/01/2026
            'closed_by',                      # new - 2/11/2026
            'opened_by',                      # new - 2/11/2026
            "location.state",                 # new - 2/11/2026
            "location.country",               # new - 2/11/2026
            "location.city",                  # new - 2/11/2026
            "location.street",                # new - 2/11/2026
            "location.phone",                 # new - 2/11/2026
        ]
    },
    {
        'table_id' : 'sc_task',
        'daysago_query_fields':'sys_updated_on',
        'additional_query' : '',
        'id_fields': ['number'],
        'fields_new':[
            'sys_id',                   # new - 3/01/2026
            "location.state",           # new - 2/11/2026
            "location.country",         # new - 2/11/2026
            "location.city",            # new - 2/11/2026
            "location.street",          # new - 2/11/2026
            "location.phone",           # new - 2/11/2026
            "closed_by",                # new - 2/11/2026
        ],
        'fields' : [
            "number",
            "state",
            "opened_at",
            "closed_at",
            "cat_item",
            "priority",
            "location",
            "short_description",
            "contact_type",
            "cmdb_ci",
            "assignment_group",
            "assigned_to",
            "request.requested_for",
            "request.opened_by",
            "request",
            "request_item",
            "request_item.cat_item",
            "parent",
            "impact",
            "sys_updated_on",
            "sys_id",                   # new - 3/01/2026
            "location.state",           # new - 2/11/2026
            "location.country",         # new - 2/11/2026
            "location.city",            # new - 2/11/2026
            "location.street",          # new - 2/11/2026
            "location.phone",           # new - 2/11/2026
            "closed_by",                # new - 2/11/2026
        ]
    },
    {
        'table_id' : 'sc_task_metric',
        'daysago_query_fields':'mi_sys_updated_on',
        'additional_query' : 
            'mi_definition.name=Assigned to Duration' + #mi_definition = {sys_id} could be better if they ever change the name
            '^OR'+'mi_definition.name=Assigned Group Duration',
        'id_fields': ['sct_number', 'mi_definition', 'mi_value', 'mi_start'],
        'fields' : [
            "#sys id?",
            "sct_number",
            "mi_definition",
            "mi_value",
            "mi_field_value", # unique ID of the metric value that was recorded e.g. assignment group sys_id
            "mi_start",
            "mi_end",
            "mi_sys_updated_on"
        ]
    },

    {   'table_id' : 'task_sla',
        'daysago_query_fields':'sys_updated_on',
        'additional_query' : 
            'task.sys_class_name=incident'+ # Incident
            '^OR'+'task.sys_class_name=incident_task'+ # Incident Task
            '^OR'+'task.sys_class_name=sc_task'+ # Catalog Task
            '^OR'+'task.sys_class_name=project_action', # Action / User Escalation
        'id_fields': ['task', 'sla', 'start_time'],
        'fields' : [
            'task',
            'task.sys_class_name',
            'sla',
            'stage',
            'start_time',
            'planned_end_time',
            'end_time',
            'duration',
            'has_breached',
            'business_percentage',
            'schedule',
            'pause_time',
            'pause_duration',
            'timezone',
            'sla.duration',
            'sys_updated_on'
        ]
    },
    # Survey Results
    {   'table_id' : 'asmt_metric_result',
        'daysago_query_fields':['sys_updated_on','sys_created_on'],
        'additional_query' : '',
        'id_fields': ['instance', 'sys_created_on','instance_question.metric.question'],
        'fields_all':[], # Empty = Give me all the fields you can
        'fields' : [
            "instance",
            "metric",
            "metric_definition",
            "instance_question.metric.question",
            "string_value",
            "actual_value",
            "assessment_group",
            "sys_created_on",
            "sys_created_by",
            "instance.task_id",
            "instance.task_id.sys_class_name",
            "instance.taken_on",
            "instance.task_id.assignment_group"
        ]
    },
    # Worknotes and Comments
    {
        'table_id' : 'sys_journal_field',
        'daysago_query_fields':'sys_created_on',
        'additional_query' : 
            'name=incident'+
            '^OR' + 'name=incident_task'+
            '^OR' + 'name=sc_task'+
            '^' + 'element=work_notes'+
            '^OR'+'element=comments',
        'id_fields':['sys_id'],
        'fields':[
            'sys_id',
            'sys_created_on',
            'name',          # task table
            'element_id',    # ticket number
            'element',       # Type of update: work_note or comment?
            'sys_created_by',# userID that created the worknote or comment
            'value'
        ]
    }
] #more tables here as needed

# \\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\////////////////////////////////////
#                         SNOW API Functions
# ////////////////////////////////////\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\
def escape_quotes_and_commas(value):
    if isinstance(value, str):
        # First escape quotes by doubling them
        value = value.replace('"', '""')

        # Second, let's just remove any comma. Let's replace with.... a pipe |
        value = value.replace(',', '|')

        # Remove other problematic characters
        # value = value.replace('\t', ' ') # Replace tabs with spaces

        # Remove any non-printable characters
        # value = re.sub(r'[\x00-\x1f\x7f-\x9f]', '', value)

        # Clean up multiple spaces
        # value = re.sub(r'\s+', ' ', value).strip()

        # Replace newlines with spaces or another character
        # value = value.replace('\n', ' ').replace('\r', ' ')
        value = value.replace('\r', '\n')

        # If the value contains a comma or was a newline, make sure it's quoted
        #if ',' in value:             value = f'"{value}"'
        return value
    return value

# Have to perform this mapping b/c the export from OrchardNow exports in Seconds,
# but exporting from the API exports in "X Day(s) Y Hour(s) Z Minute(s) N Second(s)"
# and I'm unsure how to fix other than mapping
def duration_to_seconds_conditional(duration_str):
    """Convert duration string to total minutes only if it contains time keywords"""
    if pd.isna(duration_str) or duration_str == '':
        return duration_str

    # Convert to string if it's not already
    duration_str = str(duration_str)

    # Check if the string contains any of the time unit keywords
    if not any(keyword in duration_str.lower() for keyword in ['day', 'hour', 'minute', 'second']):
        if pd.isna(duration_str) or duration_str is None or duration_str=='':
            return "0"
        else:
            return duration_str # int(float(duration_str))
        
    # Initialize values
    days = hours = minutes = seconds = 0

    # Extract days
    days_match = re.search(r'(\d+)\s*day?', duration_str, re.IGNORECASE)
    if days_match:
        days = int(days_match.group(1))

    # Extract hours
    hours_match = re.search(r'(\d+)\s*hour?', duration_str, re.IGNORECASE)
    if hours_match:
        hours = int(hours_match.group(1))

    # Extract minutes
    minutes_match = re.search(r'(\d+)\s*minute?', duration_str, re.IGNORECASE)
    if minutes_match:
        minutes = int(minutes_match.group(1))

    # Extract seconds
    seconds_match = re.search(r'(\d+)\s*second?', duration_str, re.IGNORECASE)
    if seconds_match:
        seconds = int(seconds_match.group(1))
         
    # Convert to total minutes
    total_seconds = (days * 24 * 60 * 60) + (hours * 60 * 60) + (minutes * 60) + seconds
    return total_seconds

def API_call(table_id, fields, query, instance='sandbox', page_limit=50000, max_records=None, initial_offset=0, pagination_cap = 1000000):
    logger.info(LOG_PREFIX + "CALLING FUNCTION: API_call")
    # Authentication setup
    auth = get_api_credentials(RUNNING_LOCALLY)
    u = next(iter(auth))

    base_url = f'https://{instance}.service-now.com/api/now/'

    # Build URL with parameters (not headers)
    url = f"{base_url}table/{table_id}"

    logger.info(LOG_PREFIX + f"Testing connection to: {url}")
    # logger.info(LOG_PREFIX + f"Parameters: {params}")
    # logger.info(LOG_PREFIX + f"Authentication: {u} (password hidden)")

    all_records = []
    no_records_found_last_pull = False
    offset = initial_offset
    total_records = None
    page_estimate = "?"
    page_num = 1

    logger.info(LOG_PREFIX + f"Starting paginated API call to: {url}")
    logger.info(LOG_PREFIX + f"Page limit: {page_limit:,}. Max records: {max_records or 'All'}")

    while True:
        params = {
            'sysparm_limit': page_limit,
            'sysparm_offset': offset,
            'sysparm_display_value': 'true',
            'sysparm_exclude_reference_link': 'true',
            'sysparm_fields': ','.join(fields),
            'sysparm_query': query
        }
        logger.info(LOG_PREFIX + "-"*40)
        logger.info(LOG_PREFIX + f"Fetching page {page_num} (offset: {offset})...")
        try:
            # Make the API call with timeout
            response = requests.get(url, auth=auth, params=params, timeout=600) # timeout=10min

            if response.status_code != 200:
                error_msg = LOG_PREFIX + f"ERROR: HTTP {response.status_code} :: Response Text: {response.text}"
                logger.error(error_msg)
                raise ValueError(error_msg)
                break

            # logger.info(LOG_PREFIX + f"Response Status Code: {response.status_code}")
            # logger.info(LOG_PREFIX + f"Response Headers: {dict(response.headers)}")

            # Get total count from headers (if available)
            if total_records is None and 'X-Total-Count' in response.headers:
                total_records = int(response.headers['X-Total-Count'])
                logger.info(LOG_PREFIX + f"Total records available: {total_records:,}")
                page_estimate = math.ceil(total_records / page_limit)
                logger.info(LOG_PREFIX + f"Estimated Page count: {page_estimate}")
                
            # Parse JSON response
            data = response.json()

            if 'result' not in data:
                error_msg = LOG_PREFIX + f"ERROR: No 'result' key in response\nFull Response: {data}"
                logger.error(error_msg)
                raise ValueError(error_msg)
                break

            records = data['result']
            num_records = len(records)
            logger.info(LOG_PREFIX + f"Successfully fetched {num_records:,} records on page {page_num} of {page_estimate}")
            
            if num_records == 0:
                logger.info(LOG_PREFIX + "No more records found. Finishing...")
                break

            all_records.extend(records)
            logger.info(LOG_PREFIX + f"Total records collected so far: {len(all_records):,}")

            # Check if we've reached the user-defined max_records limit
            if max_records and len(all_records) >= max_records:
                logger.info(LOG_PREFIX + f"Reached max_records limit of {max_records:,}")
                all_records = all_records[:max_records]
                break

            # Check if we've reached the system pagination_cap
            if (
                    num_records == 0
                    and (
                        len(all_records) >= pagination_cap
                        or (
                            max_records
                            and num_records >= max_records
                        )
                    )
                ):
                if no_records_found_last_pull:
                    logger.warning(LOG_PREFIX + f"WARNING: Reached hard pagination_cap of {pagination_cap:,}. Stopping here.")
                    break
                else:
                    logger.warning(LOG_PREFIX + f"Received fewer records than page limit - going to try one more time")
                no_records_found_last_pull = True
            else: 
                no_records_found_last_pull=False

            # Prepare for next page
            offset += page_limit
            page_num += 1

        except requests.exceptions.Timeout:
            logger.error(LOG_PREFIX + f"TIMEOUT ERROR: API call timed out after 600s on page {page_num}")
            raise
        except Exception as e:
            logger.error(LOG_PREFIX + f"UNEXPECTED ERROR: {str(e)}")
            raise e

    # Create DataFrame 
    df = pd.DataFrame(all_records)

    logger.info(LOG_PREFIX + f"DataFrame shape: {df.shape}")
    logger.info(LOG_PREFIX + f"DataFrame columns: {df.columns.tolist()}")
    logger.info(LOG_PREFIX + "First few records:")
    logger.info(LOG_PREFIX + f"{df.head()}")

    return df

# \\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\////////////////////////////////////
#                                MAIN FUNCTIONS
# ////////////////////////////////////\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\
def get_csv_file(input_file_path):
    logger.info(LOG_PREFIX + f"Attempting to Open: {input_file_path}")

    # List of encodings to try in order
    encodings = ['utf-8', 'cp1252', 'latin-1']

    for encoding in encodings:
        try:
            logger.info(LOG_PREFIX + f"Trying encoding: {encoding}")
            df = pd.read_csv(
                input_file_path,
                encoding=encoding,
                quoting=csv.QUOTE_ALL,
                escapechar='\\',
                doublequote=True,
                low_memory=False
            )
            logger.info(LOG_PREFIX + f'Successfully read file with {encoding} encoding')
            return df
        except FileNotFoundError: 
            return pd.DataFrame()
        except UnicodeDecodeError as e:
            logger.warning(LOG_PREFIX + f'Faile to read file with {encoding} encoding, Error: {e}')
            continue
        except (PermissionError, Exception) as e:
            error_msg = LOG_PREFIX + f'Failed to access file {input_file_path}, error: {e}'
            logger.error(error_msg)
            raise e
        
    # If all encodings fail
    error_msg = LOG_PREFIX + f'Failed to read file with all attempted codings: {encodings}'
    logger.error(error_msg)
    raise ValueError(error_msg)

def update_to_cumulative(df_update, df_cumulative, table_id, id_columns, indent=1, save_even_if_no_update=False):
    logger.info(LOG_PREFIX + f"Function called: update_to_cumulative")
    # python_file_folder = os.path.dirname(os.path.abspath(__file__))
    # update_file_path = os.path.join(python_file_folder, update_file_name)
    # cumulative_file_path = os.path.join(python_file_folder, cumulative_file_name)

    # Define indent_str
    indent_str = '    '  # four spaces

    if df_update.empty:
        if save_even_if_no_update==False: #
            logger.warn(LOG_PREFIX + indent_str*indent + f'- NO UPDATES from API call')
            return
        
    df_new = pd.DataFrame()

    if not df_cumulative.empty:
        logger.info(LOG_PREFIX + f"Combining cumulative and updates")
        df_new = pd.concat([df_update, df_cumulative])
        df_new = df_new.drop_duplicates(subset=id_columns,keep='first')

    # Cumulative not found - assume we're starting from nothing
    else:
        logger.info(LOG_PREFIX + f"No Cumulative File found. Assuming that an initial pull is being performed and continuing.")
        df_new = df_update

    count_update=df_update.shape[0]
    count_cumulative=df_cumulative.shape[0]
    count_new = df_new.shape[0] - count_cumulative
    logger.info(LOG_PREFIX + indent_str*indent + f'- Initial Cumulative count: {count_cumulative:,}')
    logger.info(LOG_PREFIX + indent_str*indent + f'- Updated rows: {count_update-count_new:,}')
    logger.info(LOG_PREFIX + indent_str*indent + f'- New rows: {count_new:,}')

    # Write to CSV
    output_file_path = func_path_output_cumulative(table_id)
    logger.info(LOG_PREFIX + f"Saving updated cumulative file to: {output_file_path}")
    df_new.to_csv(output_file_path,
                index=False,
                quoting=csv.QUOTE_ALL,
                escapechar='\\',
                doublequote=True,
                encoding='UTF-8')
    logger.info(LOG_PREFIX + f"Processing complete.")

# Tries to convert to float first, then tries int
def safe_int_convert(value):
    try:
        if pd.isna(value):
            return 0
        return int(float(value))
    except (ValueError, TypeError):
        return 0

def massage_df(df, column_ids, fields):
    logger.info(LOG_PREFIX + f"Dropping duplicates b/c sometimes data is weird.")
    df = df.drop_duplicates(subset=column_ids)

    logger.info(LOG_PREFIX + f"Processing data to be more CSV friendly.")
    df = df.map(escape_quotes_and_commas)

    logger.info(LOG_PREFIX + f"Finding duration columns.")
    duration_columns = [col for col in df.columns if 'duration' in col.lower()]
    logger.info(LOG_PREFIX + f"Converting (as needed) these 'Duration' columns: {duration_columns}")
    for col in duration_columns:
        df[col] = df[col].map(duration_to_seconds_conditional)
        
        df[col] = df[col].apply(safe_int_convert)

    if fields:
        logger.info(LOG_PREFIX + f"Putting the fields in the correct order.")
        df = df.reindex(columns=fields)

    return df

def split_unique_rows(df1, df2, id_fields, df1_name='df1', df2_name='df2'):
    """
    Compare two dataframes and return two dataframes with only unique rows.
    Each output dataframe contains rows that don't exist in the other dataframe.

    Parameters:
    -----------
    df1 : pd.DataFrame
        First dataframe
    df2 : pd.DataFrame
        Second dataframe
    id_fields : list
        List of column names to use for comparison (ID fields)

    Returns:
    --------
    tuple of (pd.DataFrame, pd.DataFrame)
        - df1_unique: Rows from df1 that don't exist in df2
        - df2_unique: Rows from df2 that don't exist in df1
    """
    # Create composite keys for comparison
    df1_keys = df1[id_fields].apply(lambda x: tuple(x), axis=1)
    df2_keys = df2[id_fields].apply(lambda x: tuple(x), axis=1)

    # Find rows unique to each dataframe
    df1_unique_mask = ~df1_keys.isin(df2_keys)
    df2_unique_mask = ~df2_keys.isin(df1_keys)

    # Filter to get unique rows
    df1_unique = df1[df1_unique_mask].copy()
    df2_unique = df2[df2_unique_mask].copy()

    print(f"Comparison based on fields: {id_fields}")
    print(f"Rows unique to {df1_name}: {len(df1_unique)}")
    print(f"Rows unique to {df2_name}: {len(df2_unique)}")
    print(f"Rows in common: {len(df1) - len(df1_unique)}")

    return df1_unique, df2_unique

# Alternative: Filter ROWS where ID fields match filtered values
def filter_rows_by_id_values(df, id_fields, filtered_values):
    # Create a boolean mask that checks if any ID field matches filtered_values
    mask = pd.Series([False] * len(df), index=df.index)

    for id_field in id_fields:
        if id_field in df.columns:
            mask = mask | df[id_field].isin(filtered_values)

    return df[mask]

def build_query(daysago_new_rows, daysago_query_fields, additional_query=''):
    query = ''
    additional_query = '^' + additional_query if additional_query else ''
    if not isinstance(daysago_query_fields, list):
        daysago_query_fields = [daysago_query_fields]
    query = '^OR'.join([f'{field}RELATIVEGT@dayofweek@ago@{daysago_new_rows}' for field in daysago_query_fields])

    query = query + additional_query
    query = [query]
    return query

def snow_pull_new_rows(instance, table_config, daysago):
    table_id = table_config['table_id']

    daysago_query_fields = table_config['daysago_query_fields']
    additional_query = table_config['additional_query'] if 'additional_query' in table_config else ''

    id_fields = table_config['id_fields']
    fields = table_config['fields']

    # ----------------------------------------------------
    query = build_query(daysago, daysago_query_fields, additional_query)

    logger.info(LOG_PREFIX + pad_logging())
    logger.info(LOG_PREFIX + pad_logging(f"SNOW Table: {table_id}"))

    logger.info(LOG_PREFIX + f"PULLING API Data for {table_id}")
    df_api = API_call(
        instance=instance,
        table_id=table_id,
        query=query,
        fields=fields
        #total_limit=5, # Very small limit for testing
        #page_limit=5
    )

    if df_api is not None and len(df_api) > 0:
        logger.info(LOG_PREFIX + "==== SUCCESS! API is working ====")
        logger.info(LOG_PREFIX + f"Retrieved {len(df_api)} records successfully")
    else:
        error_msg = LOG_PREFIX + f"=== probable failure!!! ===\n"
        error_msg += f"API call on Table {table_id} yielded no records. Check authentication, permissions, or network connectivity"
        logger.error(error_msg)
        raise ValueError(error_msg)
    # df_api.to_excel(func_path_archive_api_newrows(table_id)+'.xlsx', index=False)
    df_api = massage_df(df_api, id_fields, fields)

    # save the API data separately
    output_file = func_path_archive_api_newrows(table_id)
    logger.info(LOG_PREFIX + f"ATTEMPTING TO BACKUP API FILE: {output_file}")
    df_api.to_csv(output_file, index=False, encoding='utf-8')
    logger.info(LOG_PREFIX + f"Data saved to {output_file}")

    cumulative_file_path = func_path_input_cumulative(table_id)
    df_cumulative = get_csv_file(cumulative_file_path)

    # Remove the columns we no longer need (removing them from the 'fields' variable removes them here)
    df_cumulative.drop(columns=df_cumulative.columns.difference(fields), inplace=True)

    if (not df_cumulative.empty
        # don't back up if API is empty, UNLESS we're also massaging the main file
        or df_api.empty
        ):
        cumulative_archive_path = func_path_archive_cumulative_newrows(table_id)
        logger.info(LOG_PREFIX + f"Backing up cumulative file (before updating): {cumulative_archive_path}")
        df_cumulative.to_csv(
            cumulative_archive_path,
            index=False,
            quoting=csv.QUOTE_ALL,
            escapechar='\\',
            doublequote=True,
            encoding='UTF-8'
        )

    update_to_cumulative(df_api, df_cumulative, table_id, id_fields, save_even_if_no_update=MASSAGE_CUMULATIVE_FILE)

def snow_pull_new_columns(instance, table_config, daysago):
    """
    Pull only specific new columns for recent records and merge with existing data.

    Args:
        instance: servicenow instance name
        table_config: dictionary with fields:
            table_id: ServiceNow Table name (not display name)
            id_fields: field(s) that allow unique identification of records in this table
            new_fields: the new fields we want
            fields: all fields (including new ones) so that it can be sorted after.
            daysago_query_fields: used when filtering tickets by "new"
            additional_query: str - additional queries to narrow down data
        daysago: integer to say how many days ago are we pulling data (up to today)
    """

    # SETUP ---------------------------------------------------------
    table_id = table_config['table_id']
    logger.info(LOG_PREFIX + pad_logging(f"UPDATE: ADDING COLUMNS FOR: {table_id}"))

    fields_new = table_config['fields_new'] if 'fields_new' in table_config else ''
    if not fields_new:
        logger.info(LOG_PREFIX + pad_logging(f"No new fields, skipping table: {table_id}"))
        return
    
    daysago_query_fields = table_config['daysago_query_fields']
    additional_query = table_config['additional_query'] if 'additional_query' in table_config else ''
    query = build_query(daysago, daysago_query_fields, additional_query)

    id_fields = table_config['id_fields']
    fields_all = table_config['fields']

    # Ensure ID fields are included in fields_new
    fields_to_pull = list(set(id_fields + fields_new))

    # PULL NEW COLUMNS ----------------------------------------------

    logger.info(LOG_PREFIX + f"Pulling new_cols data for fields: {fields_to_pull}")

    # Pull new_cols data
    df_new_cols = API_call(
        instance=instance,
        table_id=table_id,
        query=query,
        fields=fields_to_pull
    )
    df_new_cols = massage_df(df_new_cols, id_fields, fields_to_pull)

    if df_new_cols is None or df_new_cols.empty:
            error_msg = LOG_PREFIX + f"No new_cols data retrieved for {table_id}"
            logger.error(error_msg)
            raise ValueError(error_msg)
    
    # save the API data separately
    output_file = func_path_archive_api_newcols(table_id)
    logger.info(LOG_PREFIX + f"ATTEMPTING TO BACKUP API FILE: {output_file}")
    df_new_cols.to_csv(output_file, index=False, encoding='utf-8')
    logger.info(LOG_PREFIX + f"Data saved to {output_file}")

    logger.info(LOG_PREFIX + f"Retrieved {len(df_new_cols)} new_cols records")

    # Massage the new_cols data
    df_new_cols = massage_df(df_new_cols, id_fields, fields_to_pull)

    # PULL CUMULATIVE FILE ----------------------------------------------
    
    # Load existing cumulative data
    cumulative_file_path = func_path_input_cumulative(table_id)
    df_cumulative = get_csv_file(cumulative_file_path)

    if df_cumulative.empty:
        error_msg = LOG_PREFIX + f"No cumulative file found for {table_id}"
        logger.error(error_msg)
        raise ValueError(error_msg)
    
    # Backup cumulative file
    cumulative_archive_path = func_path_archive_cumulative_newcols(table_id)
    logger.info(LOG_PREFIX + f"Backing up cumulative file: {cumulative_archive_path}")
    df_cumulative.to_csv(
        cumulative_archive_path,
        index=False,
        quoting=csv.QUOTE_ALL,
        escapechar='\\',
        doublequote=True,
        encoding='UTF-8'
    )

    # ADD NEW COLUMNS (and record unique values in both) ------------------

    df_only_in_new_cols, df_only_in_cumulative = split_unique_rows(df_new_cols, df_cumulative, id_fields, 'df_new_cols', 'df_cumulative')

    # Log the ticket numbers
    if not df_only_in_new_cols.empty:
        logger.info(LOG_PREFIX + f"Records in new_cols but not cumulative: {len(df_only_in_new_cols)}")
        logger.info(LOG_PREFIX + f"Records only in New Column File: {sorted(list(df_only_in_new_cols))[:50]}") # Log first 50
        path = func_path_new_cols_onlynew(table_id)
        df_only_in_new_cols.to_csv(
            path,
            index=False,
            quoting=csv.QUOTE_ALL,
            escapechar='\\',
            doublequote=True,
            encoding='UTF-8'
        )

    if not df_only_in_cumulative.empty:
        logger.info(LOG_PREFIX + f"Records in cumulative but not new_cols: {len(df_only_in_cumulative)}")
        logger.info(LOG_PREFIX + f"Missing ticket IDs (sample): {sorted(list(df_only_in_cumulative))[:50]}")
        path = func_path_new_cols_onlycumulative(table_id)
        df_only_in_cumulative.to_csv(
            path,
            index=False,
            quoting=csv.QUOTE_ALL,
            escapechar='\\',
            doublequote=True,
            encoding='UTF-8'
        )

    # Merge new_cols data with cumulative ----------------------------------------------
    # First, drop the existing columns from cumulative if they exist.
    existing_new_cols = [col for col in fields_new if col in df_cumulative.columns and col not in id_fields]
    if existing_new_cols:
        logger.info(LOG_PREFIX + f"Dropping existing columns from cumulative: {existing_new_cols}")
        df_cumulative = df_cumulative.drop(columns=existing_new_cols)

    # Merge on ID fields
    logger.info(LOG_PREFIX + f"Merging new_cols data with cumulative on: {id_fields}")
    df_updated = df_cumulative.merge(
        df_new_cols[fields_to_pull],
        on=id_fields,
        how='left',
        suffixes=('', '_new')
    )
    # Remove the columns we no longer need (removing them from the 'fields' variable removes them here)
    df_updated.drop(columns=df_updated.columns.difference(fields_all), inplace=True)

    # Count how many records were updated
    updated_count = df_updated[fields_new[0]].notna().sum()
    logger.info(LOG_PREFIX + f"Updated {updated_count} records with new column data")

    # ----------------------------------------------------------------------------------
    # Sort DataFrame columns by provided order.
    # Raises error if columns don't match exactly.
    df_cols = set(df_updated)
    order_cols = set(fields_all)

    extra = df_cols - order_cols
    if extra: raise ValueError(f"Added Columns are missing from the 'fields' value of the table {table_id}: {sorted(extra)}")
    
    # Order the columns
    df_updated = df_updated[fields_all]

    # ----------------------------------------------------------------------------------

    # Save updated cumulative file
    output_file_path = func_path_output_cumulative(table_id)
    logger.info(LOG_PREFIX + f"Saving updated cumulative file to: {output_file_path}")
    df_updated.to_csv(
        output_file_path,
        index=False,
        quoting=csv.QUOTE_ALL,
        escapechar='\\',
        doublequote=True,
        encoding='UTF-8'
        )
    
    logger.info(LOG_PREFIX + f"New Columns update complete for {table_id}")

    # return {
    #     'new_records': list(new_records),
    #     'missing_records': list(missing_records),
        #     'updated_count': updated_count
        # }

def f_massage_cumulative_file(table_config):
    table_id = table_config['table_id']
    logger.info(LOG_PREFIX + pad_logging(f"UPDATE: MASSAGING cumulative file for: {table_id}"))
    id_fields = table_config['id_fields']
    fields = table_config['fields']

    cumulative_file_path = func_path_input_cumulative(table_id)
    df_cumulative = get_csv_file(cumulative_file_path)

    if (not df_cumulative.empty):
        cumulative_archive_path = func_path_archive_cumulative_massaged(table_id)
        logger.info(LOG_PREFIX + f"Backing up cumulative file (before massaging): {cumulative_archive_path}")
        df_cumulative.to_csv(
            cumulative_archive_path,
            index=False,
            quoting=csv.QUOTE_ALL,
            escapechar='\\',
            doublequote=True,
            encoding='UTF-8'
        )

        df_cumulative = massage_df(df_cumulative, id_fields, fields)
        logger.info(LOG_PREFIX + f"Saving massaged cumulative file: {cumulative_archive_path}")
        df_cumulative.to_csv(
            cumulative_file_path,
            index=False,
            quoting=csv.QUOTE_ALL,
            escapechar='\\',
            doublequote=True,
            encoding='UTF-8'
        )

def main_loop(
    instance,
    table_configs,
    pull_new_rows=True,
    daysago_new_rows = 8,
    pull_new_columns=False,
    daysago_new_columns = 440,
    massage_cumulative_file = False
    ):
    for table_config in table_configs:
        table_id=table_config['table_id']

        # For troubleshooting purposes we need to be able to easily pull specific tables.
        if (
            TABLES_TO_PROCESS is not None
            and len(TABLES_TO_PROCESS)>0
            and table_id not in TABLES_TO_PROCESS
        ):
            continue

        if(massage_cumulative_file): f_massage_cumulative_file(table_config)

        if(pull_new_columns): snow_pull_new_columns(instance, table_config, daysago_new_columns)

        if(pull_new_rows): snow_pull_new_rows(instance, table_config, daysago_new_rows)

# pull_onnow_rows(table_configs, instance, daysago_new_rows)
main_loop(
    INSTANCE,
    TABLE_CONFIGS,
    PULL_NEW_ROWS, 
    DAYSAGO_NEW_ROWS,
    PULL_NEW_COLUMNS,
    DAYSAGO_NEW_COLUMNS,
    MASSAGE_CUMULATIVE_FILE
)

# ----------------------------------------------------------------
# ----------------------------------------------------------------
# ----------------------------------------------------------------

if not RUNNING_LOCALLY:
    job.commit()
logger.info(LOG_PREFIX + "Program Complete")