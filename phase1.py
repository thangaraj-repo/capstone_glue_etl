import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
from awsglue import DynamicFrame

def sparkSqlQuery(glueContext, query, mapping, transformation_ctx) -> DynamicFrame:
    for alias, frame in mapping.items():
        frame.toDF().createOrReplaceTempView(alias)
    result = spark.sql(query)
    return DynamicFrame.fromDF(result, glueContext, transformation_ctx)
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

# Script generated for node customer_data
customer_data_node1755224783354 = glueContext.create_dynamic_frame.from_catalog(database="capstone_db", table_name="customers_dataset_csv", transformation_ctx="customer_data_node1755224783354")

# Script generated for node SQL Query
SqlQuery7060 = '''
select customer_id, name, email, zip_code,created_at from (
select *,row_number()over(partition by customer_id order by customer_id)as rn from myDataSource
)x where email is not null or zip_code is not null
'''
SQLQuery_node1755224820234 = sparkSqlQuery(glueContext, query = SqlQuery7060, mapping = {"myDataSource":customer_data_node1755224783354}, transformation_ctx = "SQLQuery_node1755224820234")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1755224820234, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1755222410324", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1755224840317 = glueContext.write_dynamic_frame.from_options(frame=SQLQuery_node1755224820234, connection_type="s3", format="glueparquet", connection_options={"path": "s3://s3hedis/capstoneproj/Customer_Data_Cleaned/", "partitionKeys": []}, format_options={"compression": "snappy"}, transformation_ctx="AmazonS3_node1755224840317")

job.commit()