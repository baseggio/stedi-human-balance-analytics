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

# Script generated for node step trainer trusted
steptrainertrusted_node1773662898437 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="step_trainer_trusted", transformation_ctx="steptrainertrusted_node1773662898437")

# Script generated for node accelerometer trusted
accelerometertrusted_node1773662931568 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="accelerometer_trusted", transformation_ctx="accelerometertrusted_node1773662931568")

# Script generated for node SQL Query
SqlQuery1502 = '''
select * from step_trainer_trusted s
join accelerometer_trusted a 
on s.sensorreadingtime = a.timestamp
'''
SQLQuery_node1773664289766 = sparkSqlQuery(glueContext, query = SqlQuery1502, mapping = {"step_trainer_trusted":steptrainertrusted_node1773662898437, "accelerometer_trusted":accelerometertrusted_node1773662931568}, transformation_ctx = "SQLQuery_node1773664289766")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1773664289766, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1773662464566", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1773663450688 = glueContext.getSink(path="s3://stedi-project/machine_learning/curated/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1773663450688")
AmazonS3_node1773663450688.setCatalogInfo(catalogDatabase="stedi",catalogTableName="machine_learning_curated")
AmazonS3_node1773663450688.setFormat("json")
AmazonS3_node1773663450688.writeFrame(SQLQuery_node1773664289766)
job.commit()