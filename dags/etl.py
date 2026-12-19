from datetime import datetime, timedelta

from airflow.sdk import DAG, task
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


## Define the DAG
with DAG(
    dag_id='nasa_apod_postgres',
    start_date=datetime.now() - timedelta(days=1),
    schedule='@daily',
    catchup=False
) as dag:

    # Step 1 : Create the table if it doesn't exist
    @task
    def create_table():
        ## initialize the PostgresHook
        postgres_hook = PostgresHook(postgres_conn_id="my_postgres_connection")

        ## SQL Query to create Table
        create_table_query = """
        CREATE TABLE IF NOT EXISTS apod_data (
            id SERIAL PRIMARY KEY,
            title VARCHAR(255),
            explanation TEXT,
            url TEXT,
            date DATE,
            media_type VARCHAR(50)
        );
        """
        ## Execute the Table creation query
        postgres_hook.run(create_table_query)


    # Step 2 : Extract the NASA API Data(APOD) - Astronomy Picture of the Day (Extract Pipeline)
    ## https://api.nasa.gov/planetary/apod?api_key=<your_api_key>
    extract_apod = HttpOperator(
        task_id='extract_apod',
        http_conn_id='nasa_api',  # connection ID defined in Airflow for NASA API
        endpoint='planetary/apod',  # NASA API endpoint for APOD
        method='GET',
        data={"api_key": "{{ conn.nasa_api.extra_dejson.api_key }}"},  # API key from the connection
        response_filter=lambda response: response.json(),  # convert response to JSON
    )



    # Step 3 : Transform the Data (Pick info that needs to be saved)
    @task
    def transform_apod_data(response):
        apod_data={
            'title': response.get('title', ''),
            'explanation': response.get('explanation', ''),
            'url': response.get('url', ''),
            'date': response.get('date', ''),
            'media_type': response.get('media_type', '')
        }
        return apod_data



    # Step 4 : Load the data into PostgresSQL
    @task
    def load_data_to_postgres(apod_data):
        # initialize the PostgresHook
        postgres_hook = PostgresHook(postgres_conn_id='my_postgres_connection')

        # Define the SQL Insert query
        insert_query = """
        INSERT INTO apod_data (title, explanation, url, date, media_type)
        VALUES (%s, %s, %s, %s, %s);
        """

        # Execute the SQL Query
        postgres_hook.run(insert_query, parameters=(
            apod_data['title'],
            apod_data['explanation'],
            apod_data['url'],
            apod_data['date'],
            apod_data['media_type']
        ))


    # Step 5 : Verify the data with DBViewer




    # Step 6 : Define the task dependencies

    # Extract
    create_table() >> extract_apod ## Ensure the table is created before extraction
    api_response = extract_apod.output

    # Transform
    transformed_data = transform_apod_data(api_response)

    # Load
    load_data_to_postgres(transformed_data)
