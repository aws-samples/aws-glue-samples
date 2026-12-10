# Trace data from source tables to Amazon SageMaker AI models with data lineage in the AWS Glue Data Catalog

Sample code for the AWS Big Data Blog post of the same name. One AWS CloudFormation template builds the demand forecasting pipeline of a fictional online retailer, a state machine that runs the story of the post, and the AWS Context agent context that gives agents the pipeline's lineage.

## What the stack creates

| Resource | Name |
| --- | --- |
| Amazon S3 bucket | `retail-lineage-<account-id>-<region>` |
| IAM role for AWS Glue | `RetailGlueLineageRole-<region>` (includes `glue:PostLineageEvent`) |
| IAM role for SageMaker AI | `RetailSageMakerRole-<region>` |
| IAM role for the state machine | `RetailLineageWalkthroughRole-<region>` |
| Data Catalog databases | `retail_raw`, `retail_curated`, `retail_ml` |
| AWS Glue 6.1 jobs | `retail-seed`, `curate-orders`, `curate-inventory`, `build-demand-features` |
| IAM role for AWS Context ingestion | `RetailContextIngestionRole-<region>` (AWS Glue assumes it to send catalog metadata and lineage) |
| AWS Step Functions state machine | `retail-lineage-walkthrough` |
| AWS Context connection and agent context | both named `retail-lineage`; the connection covers the three databases and SageMaker AI |
| Lineage export | turned on, to the `lineage.events` table in the `aws-catalog` table bucket |

The state machine creates the tables, two SageMaker AI training jobs (`demand-forecast-train-v11`, `demand-forecast-train-v12`), and two models (`demand-forecast-v11`, `demand-forecast-v12`).

## Prerequisites

- An AWS account in US East (N. Virginia), US West (Oregon), or Europe (Ireland), the Regions where AWS Context is available.
- AWS Glue auto-discovery turned on for the account (`aws glue get-catalog-discovery` returns `OPTED_IN`). AWS Glue sends metadata to AWS Context only when it is on.
- Permissions to create the resources above, including IAM roles.
- To run the Athena queries on the lineage table: the Amazon S3 Tables integration with AWS analytics services turned on in the Region, which creates the `s3tablescatalog` catalog (without it, Athena returns `CATALOG_NOT_FOUND`), and AWS Lake Formation `SELECT` on the lineage `events` table for the principal that queries. The stack turns on the lineage export but not this integration. See [Integrating Amazon S3 Tables with AWS analytics services](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-integrating-aws.html) and [Turning on the lineage system table](https://docs.aws.amazon.com/glue/latest/dg/catalog-lineage-system-table-enable.html#grant-read-access).
- An account where IAM policies control access to the AWS Glue Data Catalog (the default), and where the Data Catalog is not encrypted with a customer managed AWS KMS key.

## Deploy and run

1. In the AWS CloudFormation console, create a stack from `template.yaml`. Name it `retail-lineage` and acknowledge the IAM capabilities. Creation takes about 5 minutes.
2. In the AWS Step Functions console, open the state machine `retail-lineage-walkthrough` and choose **Start execution**.

The execution runs `retail-seed`, `curate-orders`, `curate-inventory`, and `build-demand-features`, trains `v11`, reruns `curate-inventory` with the edit that drops `in_transit_qty`, reruns `build-demand-features`, and trains `v12`. It takes about 25 minutes. Lineage appears a few minutes after each job finishes, and AWS Context ingests it shortly after. The stack outputs `AgentContextId` and `McpServerUrl` for connecting an agent.

SageMaker AI training job names must be unique and training jobs cannot be deleted. To run the walkthrough again, start an execution with new version names, for example `{"firstVersion": "v13", "secondVersion": "v14"}`.

## Clean up

1. In the SageMaker AI console, delete the models `demand-forecast-v11` and `demand-forecast-v12`.
2. In the Amazon S3 console, empty the bucket `retail-lineage-<account-id>-<region>`. The bucket is versioned, and **Empty** deletes all object versions.
3. In the AWS CloudFormation console, delete the stack. This also deletes the AWS Context agent context and connection and turns off the lineage export.

SageMaker AI training jobs cannot be deleted and cost nothing after they finish. Lineage nodes stay in the lineage graph.

## Cost

Six short AWS Glue job runs (G.1X, 3 workers), two `ml.m5.large` training jobs of a few minutes each, a few Step Functions state transitions, and a small amount of S3 storage. There are no endpoints.

## How the AWS Context setup works

AWS CloudFormation does not have resource types for AWS Context yet, and the boto3 in the AWS Lambda runtime predates the service. The custom resource `AgentContext` therefore runs a Lambda function that installs the current boto3 from PyPI when it runs (the function needs internet access), turns on the lineage export, and creates the connection and the agent context. Its code is `tools/context_setup.py`.

## Editing the job script

The AWS Glue job script is `scripts/retail_job.py`, and the AWS Context setup code is `tools/context_setup.py`. The template embeds both, so after you change either file, run `python3 tools/build_template.py` to update `template.yaml`.

## Security

The IAM roles are scoped to the resources this stack creates where the services support it: the AWS Glue role to the sample bucket, the state machine role to the four AWS Glue jobs and the SageMaker AI resources it creates, and the AWS Context ingestion role to the Data Catalog of the account. Each `iam:PassRole` names one role and the service it is passed to. The bucket blocks public access, encrypts data with SSE-S3, has versioning turned on, and denies requests that don't use TLS. Server access logging is off, because the bucket holds only synthetic sample data that you delete after the walkthrough. The stack doesn't use AWS Lake Formation or a customer managed AWS KMS key.

## Repository structure

```
template.yaml                 CloudFormation template (generated; deploy this file)
scripts/retail_job.py         AWS Glue job script for all four jobs
tools/context_setup.py        Lambda code for the AWS Context custom resource
tools/template_base.yaml      Template source with placeholders for the two files above
tools/build_template.py       Embeds the two files into template.yaml
```

## License

This library is licensed under the MIT-0 License. See the [LICENSE](../../LICENSE.txt) file.
