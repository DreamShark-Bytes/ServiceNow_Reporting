import pandas as pd
import os
import logging
import pytz
import csv
from datetime import datetime, timedelta
from typing import Union, Optional
# =================================================================
# CONFIGURATION
# =================================================================
running_locally = True
log_prefix = "SNOWQS: "
os.environ['TZ'] = 'America/Chicago'
timezone = pytz.timezone('America/Chicago')
# =================================================================
daysago = 1

instance = 'prod' # 'sandbox'
date_to_check = '2025-12-05' # 'yesterday'
tables_to_review = ['sys_journal_field'] # Leave empty for all
tables_review_data = {
    'incident_task': {
        'date_column': 'opened_at',
        'group_by_column': 'vendor'
    },
    'incident': {
        'date_column': 'opened_at',
        'group_by_column': 'priority', 
    },
    'sys_journal_field': {
        'date_column': 'sys_created_on',
        'group_by_column': 'element', 
        'aggregate_columns': ['element_id', 'name', 'element'],
        'character_count_column': 'value'
    }
}
pull_api = True # Incase we only want to massage the main data without updating it with new data
massage_main = False

bucket_name = 'external'
mid_path = 'source_system/snow_data'
file_name = lambda table_id: f'{table_id}__FROM_API_newrows.csv'
if running_locally:
    LOCAL_DATA_DIR = os.path.join(os.path.dirname(__file__), 'local_data')
    os.makedirs(LOCAL_DATA_DIR, exist_ok=True)
    
    func_path_input = lambda table_id: os.path.join(LOCAL_DATA_DIR, file_name(table_id))
else:
    func_path_input = lambda table_id: f's3://{bucket_name}/{mid_path}/{table_id}/{file_name(table_id)}'
# =================================================================
# LOGGING SETUP
# =================================================================
def pad_logging(text='', pad_char='=', width = 100):
    padding = (width - len(text)) // 2
    centered = pad_char * padding + text + pad_char * padding
    if len(centered) < width:
        centered += pad_char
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
    
    message_str = log_prefix + text
    if level=='ERROR': logger.error(message_str)
    elif level == 'DEBUG': logger.debug(message_str)
    elif level == 'WARNING': logger.warn(message_str)
    else: logger.info(message_str)
    
logger.info(log_prefix + "-"*30)
logger.info(log_prefix + "Starting process")

# ----------------------------------------------------------------------------------
# ----------------------------------------------------------------------------------
# ----------------------------------------------------------------------------------
def get_csv_file(input_file_path):
    logger.info(log_prefix + f"Attempting to Open: {input_file_path}")
    
    # List of encodings to try in order
    encodings = ['utf-8', 'cp1252', 'latin-1']
    
    for encoding in encodings:
        try:
            logger.info(log_prefix + f"Trying encoding: {encoding}")
            df = pd.read_csv(input_file_path,
                             encoding=encoding,
                             quoting=csv.QUOTE_ALL,
                             escapechar='\\',
                             doublequote=True,
                             low_memory=False)
            logger.info(log_prefix + f"Successfully read file with {encoding} encoding")
            return df
        except UnicodeDecodeError as e:
            logger.warning(log_prefix + f"Failed to read file with {encoding} encoding: {e}")
            continue
        except (FileNotFoundError, PermissionError, Exception) as e:
            logger.error(f"Failed to access file {input_file_path}: {e}")
            return pd.DataFrame()
        
    # If all encodings fail
    logger.error(log_prefix + f"Failed to read file with all attempted encodings: {encodings}")
    return pd.DataFrame()

def filter_and_group_by_date(
		df: pd.DataFrame,
		date_column: str = 'opened_at',
		target_date: Union[str, datetime, None] = None,
		group_by_column: Optional[str] = None,
		show_details: bool = True
	) -> pd.DataFrame:
    """
    Filter DataFrame by date and optionally group by specified column.
    
    Parameters
    ----------
    df : pd.DataFrame
        Input DataFrame to filter and group
    date_column : str, default='opened_at'
        Name of the date column to filter on
    target_date : str, datetime, or None, default=None
        Target date to filter. Options:
        - 'yesterday' : filters for yesterday's date
        - 'YYYY-MM-DD' : specific date string (e.g., '2026-01-05')
        - datetime object
        - None : defaults to yesterday
    group_by_column : str or None, default=None
        Column name to group by (e.g., 'assignment_group', 'priority')
        If None, returns filtered data without grouping
    show_details : bool, default=True
        Whether to print detailed summary information
        
    Returns
    -------
    pd.DataFrame
        If group_by_column is specified: grouped DataFrame with counts
        If group_by_column is None: filtered DataFrame
        
    Examples
    --------
    >>> # Filter for yesterday, group by assignment_group
    >>> result = filter_and_group_by_date(
    ...     df,
    ...     date_column='opened_at',
    ...     target_date='yesterday',
    ...     group_by_column='assignment_group'
    ... )
    
    >>> # Filter for specific date, group by priority
    >>> result = filter_and_group_by_date(
    ...     df,
    ...     date_column='opened_at',
    ...     target_date='2026-01-05',
    ...     group_by_column='priority'
    ... )
    
    >>> # Filter without grouping
    >>> result = filter_and_group_by_date(
    ...     df,
    ...     date_column='opened_at',
    ...     target_date='2026-01-04'
    ... )
    """
    
    # Validate inputs
    if date_column not in df.columns:
        raise ValueError(f"Column '{date_column}' not found in DataFrame. "
                         f"Available columns: {df.columns.tolist()}")
    
    # Make a copy to avoid modifying original
    df_copy = df.copy()
    
    # Convert date column to datetime if not already
    df_copy[date_column] = pd.to_datetime(df_copy[date_column], errors='coerce')
    
    # Check for null dates after conversion
    null_dates = df_copy[date_column].isna().sum()
    if null_dates > 0 and show_details:
        print(f"Warning: {null_dates:,} rows have invalid/null dates in '{date_column}'")
        
    # Determine target date
    if target_date is None or target_date == 'yesterday':
        target_date = datetime.now().date() - timedelta(days=1)
    elif isinstance(target_date, str):
        try:
            target_date = pd.to_datetime(target_date).date()
        except Exception as e:
            raise ValueError(f"Invalid date format: {target_date}. Use 'YYYY-MM-DD' format. Error: {e}")
    elif isinstance(target_date, datetime):
        target_date = target_date.date()
        
    # Filter for target date
    df_filtered = df_copy[df_copy[date_column].dt.date == target_date]
    
    if show_details:
        print(f"{'='*70}")
        print(f"FILTER RESULTS FOR {target_date}")
        print(f"{'='*70}")
        print(f"Date column: '{date_column}'")
        print(f"Total records on {target_date}: {len(df_filtered):,}")
        print(f"Original DataFrame size: {len(df):,}")
        print()
        
    # If no records found
    if len(df_filtered) == 0:
        if show_details:
            print(f"⚠️ No records found for {target_date}")
            print(f"{'='*70}")
        return df_filtered
    
    # If no group_by_column specified, return filtered data
    if group_by_column is None:
        if show_details:
            print("No grouping column specified. Returning filtered data.")
            print(f"{'='*70}")
        return df_filtered
    
    # Validate group_by_column exists
    if group_by_column not in df_filtered.columns:
        raise ValueError(f"Column '{group_by_column}' not found in DataFrame. "
                         f"Available columns: {df_filtered.columns.tolist()}")
    
    # Group by specified column and count
    # Use first available column for counting if 'number' doesn't exist
    count_column = 'number' if 'number' in df_filtered.columns else df_filtered.columns[0]
    
    grouped = df_filtered.groupby(group_by_column, dropna=False).agg(
        count=(count_column, 'count')
    ).reset_index()
    
    # Sort by count descending
    grouped = grouped.sort_values('count', ascending=False)
    
    # Calculate percentage
    total_count = grouped['count'].sum()
    grouped['percentage'] = (grouped['count'] / total_count * 100).round(2)
    
    if show_details:
        print(f"Grouped by: '{group_by_column}'")
        print(f"{'='*70}")
        print()
        
    # Display table
    print(grouped.to_string(index=False))
    print()
    print(f"{'='*70}")
    print(f"Summary Statistics:")
    print(f" • Total unique {group_by_column}: {len(grouped)}")
    print(f" • Total records: {total_count:,}")
    print(f" • Average per group: {total_count / len(grouped):.1f}")
    print(f" • Max count: {grouped['count'].max():,} ({grouped.iloc[0][group_by_column]})")
    print(f" • Min count: {grouped['count'].min():,}")
    print(f"{'='*70}")
    
    return grouped

def aggregate_and_count_chars(
    df: pd.DataFrame,
    group_by_columns: Union[str, list],
    text_column: str,
    separator: str = '\n---\n',
    show_details: bool = True
) -> pd.DataFrame:
    """
    Aggregate rows by specified columns and calculate total character count of combined text.
    
    Useful for analyzing ServiceNow work_notes, comments, or other text fields to understand
    character limits and data size per grouping.
    
    Parameters
    ----------
    df : pd.DataFrame
        Input DataFrame to aggregate
    group_by_columns : str or list of str
        Column(s) to group by (e.g., 'sys_id', ['priority', 'assignment_group'])
    text_column : str
        Column containing text to combine and count (e.g., 'work_notes', 'comments')
    separator : str, default='\n---\n'
        String to use when joining multiple text values
    show_details : bool, default=True
        Whether to print summary statistics
        
    Returns
    -------
    pd.DataFrame
        DataFrame with:
        - group_by_columns: The grouping column(s)
        - total_char_count: Total character count of combined text
        - record_count: Number of records in each group
        - avg_chars_per_record: Average characters per record
        
    Examples
    --------
    >>> # Analyze work_notes by ticket sys_id
    >>> result = aggregate_and_count_chars(
    ...     df,
    ...     group_by_columns='sys_id',
    ...     text_column='work_notes'
    ... )
    
    >>> # Analyze comments by priority and assignment group
    >>> result = aggregate_and_count_chars(
    ...     df,
    ...     group_by_columns=['priority', 'assignment_group'],
    ...     text_column='comments',
    ...     separator=' | '
    ... )
    """
    
    # Validate inputs
    if isinstance(group_by_columns, str):
        group_by_columns = [group_by_columns]
        
    for col in group_by_columns:
        if col not in df.columns:
            raise ValueError(f"Group column '{col}' not found in DataFrame. "
                             f"Available columns: {df.columns.tolist()}")
        
    if text_column not in df.columns:
        raise ValueError(f"Text column '{text_column}' not found in DataFrame. "
                         f"Available columns: {df.columns.tolist()}")
    
    # Make a copy to avoid modifying original
    df_copy = df.copy()
    
    # Convert text column to string and handle nulls
    df_copy[text_column] = df_copy[text_column].fillna('').astype(str)
    
    # Count null/empty values
    null_count = (df[text_column].isna() | (df[text_column] == '')).sum()
    
    # Group and aggregate
    agg_dict = {
        text_column: lambda x: separator.join(x),
        group_by_columns[0]: 'count' # Use first group column for counting
    }
    
    grouped = df_copy.groupby(group_by_columns, dropna=False).agg(
        combined_text=(text_column, lambda x: separator.join(x)),
        record_count=(group_by_columns[0], 'count')
    ).reset_index()
    
    # Calculate character counts
    grouped['total_char_count'] = grouped['combined_text'].str.len()
    grouped['avg_chars_per_record'] = (grouped['total_char_count'] / grouped['record_count']).round(2)
    
    # Sort by character count descending
    grouped = grouped.sort_values('total_char_count', ascending=False)
    
    # Drop the combined_text column from final output (keep only metrics)
    result = grouped[group_by_columns + ['total_char_count', 'record_count', 'avg_chars_per_record']].copy()
    
    if show_details:
        print(f"{'='*70}")
        print(f"CHARACTER COUNT ANALYSIS")
        print(f"{'='*70}")
        print(f"Text column: '{text_column}'")
        print(f"Grouped by: {', '.join(group_by_columns)}")
        print(f"Total groups: {len(result):,}")
        print(f"Total records analyzed: {len(df):,}")
        if null_count > 0:
            print(f"⚠️ Null/empty values in '{text_column}': {null_count:,}")
        print()
        print(f"{'='*70}")
        print("TOP 10 GROUPS BY CHARACTER COUNT:")
        print(f"{'='*70}")
        print(result.head(10).to_string(index=False))
        print()
        print(f"{'='*70}")
        print(f"Summary Statistics:")
        print(f" • Max character count: {result['total_char_count'].max():,}")
        print(f" • Min character count: {result['total_char_count'].min():,}")
        print(f" • Average character count: {result['total_char_count'].mean():,.2f}")
        print(f" • Median character count: {result['total_char_count'].median():,}")
        print(f" • Total characters across all groups: {result['total_char_count'].sum():,}")
        print(f"{'='*70}")
        
    return result

def analyze_column_char_lengths(
    df: pd.DataFrame,
    columns: Union[str, list],
    show_details: bool = True,
    show_top_n: int = 5
) -> pd.DataFrame:
    """
    Analyze character lengths for specified column(s) in a DataFrame.
    
    Provides statistics like max, min, average, and median character counts
    for text columns. Useful for understanding data size and identifying
    records that may exceed character limits.
    
    Parameters
    ----------
    df : pd.DataFrame
        Input DataFrame to analyze
    columns : str or list of str
        Column name(s) to analyze (e.g., 'work_notes', ['comments', 'description'])
    show_details : bool, default=True
        Whether to print detailed statistics and show records with max length
    show_top_n : int, default=5
        Number of longest records to display for each column
        
    Returns
    -------
    pd.DataFrame
        Summary DataFrame with statistics for each column:
        - column_name: Name of the analyzed column
        - max_length: Maximum character count
        - min_length: Minimum character count (excluding nulls)
        - avg_length: Average character count
        - median_length: Median character count
        - null_count: Number of null/empty values
        - total_records: Total number of records
        
    Examples
    --------
    >>> # Analyze single column
    >>> stats = analyze_column_char_lengths(df, 'work_notes')
    
    >>> # Analyze multiple columns
    >>> stats = analyze_column_char_lengths(
    ...     df,
    ...     columns=['work_notes', 'comments', 'description'],
    ...     show_top_n=10
    ... )
    """
    
    # Normalize columns to list
    if isinstance(columns, str):
        columns = [columns]
        
    # Validate columns exist
    for col in columns:
        if col not in df.columns:
            raise ValueError(f"Column '{col}' not found in DataFrame. "
                             f"Available columns: {df.columns.tolist()}")
        
    results = []
    
    for col in columns:
        # Make a copy and convert to string
        df_copy = df.copy()
        df_copy[col] = df_copy[col].fillna('').astype(str)
        
        # Calculate character lengths
        df_copy[f'{col}_length'] = df_copy[col].str.len()
        
        # Count nulls/empty in original
        null_count = (df[col].isna() | (df[col] == '')).sum()
        
        # Filter out empty strings for min calculation
        non_empty = df_copy[df_copy[col] != '']
        
        # Calculate statistics
        stats = {
            'column_name': col,
            'max_length': df_copy[f'{col}_length'].max(),
            'min_length': non_empty[f'{col}_length'].min() if len(non_empty) > 0 else 0,
            'avg_length': df_copy[f'{col}_length'].mean(),
            'median_length': df_copy[f'{col}_length'].median(),
            'null_count': null_count,
            'total_records': len(df)
        }
        
        results.append(stats)
        
        if show_details:
            print(f"{'='*70}")
            print(f"COLUMN: {col}")
            print(f"{'='*70}")
            print(f"Max length:    {stats['max_length']:,} characters")
            print(f"Min length:    {stats['min_length']:,} characters")
            print(f"Average:       {stats['avg_length']:.2f} characters")
            print(f"Median:        {stats['median_length']:.0f} characters")
            print(f"Null/Empty:    {stats['null_count']:,} records ({stats['null_count']/len(df)*100:.1f}%)")
            print(f"Total records: {stats['total_records']:,}")
            print()
            
            # Show records with longest values
            if len(non_empty) > 0:
                print(f"TOP {show_top_n} LONGEST RECORDS:")
                print(f"{'-'*70}")
                
                # Get top N longest records
                top_records = df_copy.nlargest(show_top_n, f'{col}_length')

        # Determine which columns to show (prioritize common ID columns)
        id_columns = []
        for id_col in ['sys_id', 'number', 'id', 'ticket_number']:
            if id_col in df.columns:
                id_columns.append(id_col)
                break
            
        # Show ID column(s), length, and preview of text
        for idx, row in top_records.iterrows():
            length = row[f'{col}_length']
            text_preview = row[col][:100] + '...' if len(row[col]) > 100 else row[col]
            
            # Show ID if available
            if id_columns:
                id_value = row[id_columns[0]]
                print(f" {id_columns[0]}: {id_value}")
                
            print(f" Length: {length:,} chars")
            print(f" Preview: {text_preview}")
            print(f" {'-'*68}")
            
        print()
        
    # Create summary DataFrame
    summary_df = pd.DataFrame(results)
    
    if show_details and len(columns) > 1:
        print(f"{'='*70}")
        print("SUMMARY COMPARISON:")
        print(f"{'='*70}")
        print(summary_df.to_string(index=False))
        print(f"{'='*70}")
        print()
        
    return summary_df

def analyze_table_char_stats(
    df: pd.DataFrame,
    show_details: bool = True
) -> pd.DataFrame:
    """
    Analyze character counts for ALL columns in a DataFrame.
    
    Returns max, min, and average character counts for each column,
    helping identify which fields have the largest text content.
    
    Parameters
    ----------
    df : pd.DataFrame
        Input DataFrame to analyze
    show_details : bool, default=True
        Whether to print detailed statistics table
        
    Returns
    -------
    pd.DataFrame
        Summary DataFrame with statistics for each column:
        - column_name: Name of the column
        - max_chars: Maximum character count in the column
        - min_chars: Minimum character count (excluding nulls/empty)
        - avg_chars: Average character count
        - median_chars: Median character count
        - null_count: Number of null/empty values
        - data_type: Original data type of the column
        
    Examples
    --------
    >>> # Analyze all columns in a table
    >>> stats = analyze_table_char_stats(df_incident)
    
    >>> # Get stats without printing
    >>> stats = analyze_table_char_stats(df_incident, show_details=False)
    
    >>> # Sort by max characters to find largest fields
    >>> stats = analyze_table_char_stats(df_incident)
    >>> largest_fields = stats.nlargest(10, 'max_chars')
    """
    
    if df.empty:
        logger.warning(log_prefix + "DataFrame is empty - cannot analyze")
        return pd.DataFrame()
    
    results = []
    
    for col in df.columns:
        # Store original data type
        original_dtype = df[col].dtype
        
        # Convert to string for character counting
        df_temp = df[col].fillna('').astype(str)
        
        # Count nulls/empty in original
        null_count = (df[col].isna() | (df[col] == '')).sum()
        
        # Calculate character lengths
        char_lengths = df_temp.str.len()
        
        # Filter out empty strings for min calculation
        non_empty_lengths = char_lengths[char_lengths > 0]
        
        # Calculate statistics
        stats = {
            'column_name': col,
            'max_chars': char_lengths.max(),
            'min_chars': non_empty_lengths.min() if len(non_empty_lengths) > 0 else 0,
            'avg_chars': char_lengths.mean(),
            'median_chars': char_lengths.median(),
            'null_count': null_count,
            'data_type': str(original_dtype)
        }
        
        results.append(stats)
        
    # Create summary DataFrame
    summary_df = pd.DataFrame(results)
    
    # Sort by max_chars descending to show largest fields first
    summary_df = summary_df.sort_values('max_chars', ascending=False).reset_index(drop=True)
    
    if show_details:
        print(f"{'='*90}")
        print(f"CHARACTER COUNT ANALYSIS FOR ALL COLUMNS")
        print(f"{'='*90}")
    print(f"Total columns analyzed: {len(summary_df)}")
    print(f"Total records in table: {len(df):,}")
    print()
    print(f"{'='*90}")
    print("COLUMNS SORTED BY MAX CHARACTER COUNT:")
    print(f"{'='*90}")
    
    # Format the display
    display_df = summary_df.copy()
    display_df['max_chars'] = display_df['max_chars'].apply(lambda x: f"{x:,}")
    display_df['min_chars'] = display_df['min_chars'].apply(lambda x: f"{x:,}")
    display_df['avg_chars'] = display_df['avg_chars'].apply(lambda x: f"{x:.1f}")
    display_df['median_chars'] = display_df['median_chars'].apply(lambda x: f"{x:.0f}")
    display_df['null_count'] = display_df['null_count'].apply(lambda x: f"{x:,}")
    
    print(display_df.to_string(index=False))
    print()
    print(f"{'='*90}")
    print("SUMMARY STATISTICS:")
    print(f" • Largest field: {summary_df.iloc[0]['column_name']} ({summary_df.iloc[0]['max_chars']:,} chars)")
    print(f" • Smallest max: {summary_df.iloc[-1]['column_name']} ({summary_df.iloc[-1]['max_chars']:,} chars)")
    print(f" • Average max across all columns: {summary_df['max_chars'].mean():.1f} chars")
    print(f" • Total null/empty values across all columns: {summary_df['null_count'].sum():,}")
    print(f"{'='*90}")
    print()
    
    return summary_df

# ----------------------------------------------------------------------------------
# ----------------------------------------------------------------------------------
# ----------------------------------------------------------------------------------
for table_id, data in tables_review_data.items():
    print(pad_logging())
    print(pad_logging(f' TABLE: {table_id} '))
    print(pad_logging())
    date_column = data['date_column']
    group_by_column = data['group_by_column']
    # For troubleshooting purposes we need to be able to easily pull specific tables.
    if (
        tables_to_review is not None
        and len(tables_to_review)>0
        and table_id not in tables_to_review
    ):
        continue
    
    path = func_path_input(table_id)
    df_sample = get_csv_file(path)
    

	# min_value = df_sample[date_column].min()
	# max_value = df_sample[date_column].max()
	# print(f"EXAMPLE 0: Column {date_column} :: MIN: {min_value}, MAX: {max_value}")
	# # Example 1: Yesterday's data grouped by assignment_group
	# print(f"EXAMPLE 1: Yesterday's data grouped by '{group_by_column}'")
	# print("-" * 70)
	# result1 = filter_and_group_by_date(
	#     df_sample,
	#     date_column=date_column,
	#     target_date=date_to_check,
	#     group_by_column=group_by_column
	# )
	# if 'character_count_column' in data:
	#     if 'aggregate_columns' in data:
	#         result1 = aggregate_and_count_chars(
	#             df=df_sample,
	#             group_by_columns=data['aggregate_columns'],
	#             text_column=data['character_count_column']
	#         )
	#     result1 = analyze_column_char_lengths(
	#         df=df_sample,
	#         columns=data['aggregate_columns'],
	#     )
    
    analyze_table_char_stats(df_sample)
