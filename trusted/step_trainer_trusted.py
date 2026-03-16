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

# Script generated for node customer curated
customercurated_node1773662931568 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="customer_curated", transformation_ctx="customercurated_node1773662931568")

# Script generated for node Amazon S3 step trainer landing
AmazonS3steptrainerlanding_node1773701679480 = glueContext.create_dynamic_frame.from_options(format_options={"multiLine": "false"}, connection_type="s3", format="json", connection_options={"paths": ["s3://stedi-project/step_trainer/landing/"], "recurse": True}, transformation_ctx="AmazonS3steptrainerlanding_node1773701679480")

# Script generated for node SQL Query
SqlQuery1775 = '''
select s.* from customer_curated c
inner join step_trainer_landing s 
on c.serialnumber = s.serialnumber
'''
SQLQuery_node1773664289766 = sparkSqlQuery(glueContext, query = SqlQuery1775, mapping = {"customer_curated":customercurated_node1773662931568, "step_trainer_landing":AmazonS3steptrainerlanding_node1773701679480}, transformation_ctx = "SQLQuery_node1773664289766")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1773664289766, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1773662464566", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1773663450688 = glueContext.getSink(path="s3://stedi-project/step_trainer/trusted/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1773663450688")
AmazonS3_node1773663450688.setCatalogInfo(catalogDatabase="stedi",catalogTableName="step_trainer_trusted")
AmazonS3_node1773663450688.setFormat("json")
AmazonS3_node1773663450688.writeFrame(SQLQuery_node1773664289766)
job.commit()