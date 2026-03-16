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

# Script generated for node accelerometer trusted
accelerometertrusted_node1773658567427 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="accelerometer_trusted", transformation_ctx="accelerometertrusted_node1773658567427")

# Script generated for node customer trusted
customertrusted_node1773658534535 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="customer_trusted", transformation_ctx="customertrusted_node1773658534535")

# Script generated for node Join
Join_node1773658602098 = Join.apply(frame1=accelerometertrusted_node1773658567427, frame2=customertrusted_node1773658534535, keys1=["user"], keys2=["email"], transformation_ctx="Join_node1773658602098")

# Script generated for node SQL Query
SqlQuery1636 = '''
select distinct
  serialnumber, 
  sharewithpublicasofdate, 
  birthday, 
  registrationdate, 
  sharewithresearchasofdate, 
  customername, 
  sharewithfriendsasofdate, 
  email, 
  lastupdatedate, 
  phone
from myDataSource
'''
SQLQuery_node1773658645330 = sparkSqlQuery(glueContext, query = SqlQuery1636, mapping = {"myDataSource":Join_node1773658602098}, transformation_ctx = "SQLQuery_node1773658645330")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1773658645330, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1773658492753", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1773658972130 = glueContext.getSink(path="s3://stedi-project/customer/curated/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1773658972130")
AmazonS3_node1773658972130.setCatalogInfo(catalogDatabase="stedi",catalogTableName="customer_curated")
AmazonS3_node1773658972130.setFormat("json")
AmazonS3_node1773658972130.writeFrame(SQLQuery_node1773658645330)
job.commit()