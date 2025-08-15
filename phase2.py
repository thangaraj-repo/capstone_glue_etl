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

# Script generated for node trans_data
trans_data_node1755231174531 = glueContext.create_dynamic_frame.from_options(format_options={"quoteChar": "\"", "withHeader": True, "separator": ",", "optimizePerformance": False}, connection_type="s3", format="csv", connection_options={"paths": ["s3://s3hedis/capstoneproj/srcfiles/transactions_dataset.csv"], "recurse": True}, transformation_ctx="trans_data_node1755231174531")

# Script generated for node cust_cleaned_data_s3
cust_cleaned_data_s3_node1755230364002 = glueContext.create_dynamic_frame.from_options(format_options={}, connection_type="s3", format="parquet", connection_options={"paths": ["s3://s3hedis/capstoneproj/Customer_Data_Cleaned/"], "recurse": True}, transformation_ctx="cust_cleaned_data_s3_node1755230364002")

# Script generated for node geolocation
geolocation_node1755230497459 = glueContext.create_dynamic_frame.from_catalog(database="capstone_db", table_name="geolocation_dataset_json", transformation_ctx="geolocation_node1755230497459")

# Script generated for node Renamed keys for Join_trans
RenamedkeysforJoin_trans_node1755231313074 = ApplyMapping.apply(frame=trans_data_node1755231174531, mappings=[("customer_id", "string", "right_customer_id", "string"), ("transaction_amount", "string", "right_transaction_amount", "string"), ("transaction_date", "string", "right_transaction_date", "string")], transformation_ctx="RenamedkeysforJoin_trans_node1755231313074")

# Script generated for node Renamed keys for Join
RenamedkeysforJoin_node1755232838178 = ApplyMapping.apply(frame=geolocation_node1755230497459, mappings=[("zip_code", "string", "right_zip_code", "string"), ("city", "string", "right_city", "string"), ("state", "string", "right_state", "string")], transformation_ctx="RenamedkeysforJoin_node1755232838178")

# Script generated for node Join
Join_node1755230542200 = Join.apply(frame1=cust_cleaned_data_s3_node1755230364002, frame2=RenamedkeysforJoin_node1755232838178, keys1=["zip_code"], keys2=["right_zip_code"], transformation_ctx="Join_node1755230542200")

# Script generated for node Join_trans
Join_trans_node1755231288009 = Join.apply(frame1=Join_node1755230542200, frame2=RenamedkeysforJoin_trans_node1755231313074, keys1=["customer_id"], keys2=["right_customer_id"], transformation_ctx="Join_trans_node1755231288009")

# Script generated for node SQL Query
SqlQuery7492 = '''
select customer_id,sum(right_transaction_amount) as total_transaction_amount,count(*) as transaction_count
from myDataSource
group by customer_id
'''
SQLQuery_node1755231365479 = sparkSqlQuery(glueContext, query = SqlQuery7492, mapping = {"myDataSource":Join_trans_node1755231288009}, transformation_ctx = "SQLQuery_node1755231365479")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1755231365479, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1755232432837", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1755232580664 = glueContext.write_dynamic_frame.from_options(frame=SQLQuery_node1755231365479, connection_type="s3", format="glueparquet", connection_options={"path": "s3://s3hedis/capstoneproj/aggregated_data/", "partitionKeys": []}, format_options={"compression": "snappy"}, transformation_ctx="AmazonS3_node1755232580664")

job.commit()