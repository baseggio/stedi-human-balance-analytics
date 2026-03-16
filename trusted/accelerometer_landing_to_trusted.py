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

# Script generated for node AWS Glue Data Catalog
AWSGlueDataCatalog_node1773651629531 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="customer_trusted", transformation_ctx="AWSGlueDataCatalog_node1773651629531")

# Script generated for node Amazon S3 accelerometer landing
AmazonS3accelerometerlanding_node1773700884313 = glueContext.create_dynamic_frame.from_options(format_options={"multiLine": "false"}, connection_type="s3", format="json", connection_options={"paths": ["s3://stedi-project/accelerometer/landing/"], "recurse": True}, transformation_ctx="AmazonS3accelerometerlanding_node1773700884313")

# Script generated for node Join
Join_node1773651644114 = Join.apply(frame1=AmazonS3accelerometerlanding_node1773700884313, frame2=AWSGlueDataCatalog_node1773651629531, keys1=["user"], keys2=["email"], transformation_ctx="Join_node1773651644114")

# Script generated for node SQL Query
SqlQuery1992 = '''
select
  user,
  timestamp,
  x,
  y,
  z
from myDataSource
'''
SQLQuery_node1773653885679 = sparkSqlQuery(glueContext, query = SqlQuery1992, mapping = {"myDataSource":Join_node1773651644114}, transformation_ctx = "SQLQuery_node1773653885679")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1773653885679, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1773651603029", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1773651743020 = glueContext.getSink(path="s3://stedi-project/accelerometer/trusted/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1773651743020")
AmazonS3_node1773651743020.setCatalogInfo(catalogDatabase="stedi",catalogTableName="accelerometer_trusted")
AmazonS3_node1773651743020.setFormat("json")
AmazonS3_node1773651743020.writeFrame(SQLQuery_node1773653885679)
job.commit()