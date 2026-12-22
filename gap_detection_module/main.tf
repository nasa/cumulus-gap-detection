terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}


# TODO Parameterize from vars
locals {

  region        = data.aws_region.current.name
  account_id    = data.aws_caller_identity.current.account_id
  base_url      = "https://console.aws.amazon.com/states/home"
  execution_url = "${local.base_url}?region=${local.region}#/executions/details"
  state_machines = var.state_machine_name_lst
  execution_account_id = split(":", var.report_granules_topic_arn)[4]
  execution_prefix_lst = [
          for name in local.state_machines :
          "${local.execution_url}/arn:aws:states:${local.region}:${local.execution_account_id}:execution:${name}"
        ]
  gap_functions = {
    gapUpdate = {
      timeout     = var.gap_update_lambda_timeout
      memory_size = 256
      variables = {
        LOG_LEVEL          = var.log_level
        RDS_SECRET         = aws_secretsmanager_secret.rds_admin_login.name
        RDS_PROXY_HOST     = aws_db_proxy.rds_proxy.endpoint
        CMR_ENV            = "PROD"
        DELETION_QUEUE_ARN = aws_sqs_queue.gap_detection_deletion_queue.arn
      }
    }
    gapMigrationStreamMessageCompiler = {
      timeout     = 900
      memory_size = 2048
      variables = {
        LOG_LEVEL   = var.log_level
        QUEUE_URL = aws_sqs_queue.gap_detection_ingest_queue.url
        DEPLOY_PREFIX = var.DEPLOY_NAME
        LAUNCHPAD_PASSPHRASE_SECRET_ARN = var.launchpad_passphrase_secret_arn
        LAUNCHPAD_PFX_S3_BUCKET = var.launchpad_pfx_s3_bucket
        LAUNCHPAD_PFX_S3_KEY = var.launchpad_pfx_s3_key
        LAUNCHPAD_TOKEN_ENDPOINT = var.launchpad_token_endpoint
      }
    }
    gapReporter = {
      timeout     = 900
      memory_size = 1024
      variables = {
        LOG_LEVEL         = var.log_level
        RDS_SECRET        = aws_secretsmanager_secret.rds_admin_login.name
        RDS_PROXY_HOST    = aws_db_proxy.rds_proxy.endpoint
        TOLERANCE_TABLE   = aws_dynamodb_table.tolerance_table.name
        GAP_REPORT_BUCKET = aws_s3_bucket.gap_report_bucket.id
      }
    }
    gapCreateTable = {
      variables = {
        LOG_LEVEL      = var.log_level
        RDS_SECRET     = aws_secretsmanager_secret.rds_admin_login.name
        RDS_PROXY_HOST = aws_db_proxy.rds_proxy.endpoint
      }
    }
    knownGap = {
      is_api_handler = true
      variables = {
        LOG_LEVEL      = var.log_level
        RDS_SECRET     = aws_secretsmanager_secret.rds_admin_login.name
        RDS_PROXY_HOST = aws_db_proxy.rds_proxy.endpoint
      }
    }
    gapConfig = {
      is_api_handler = true
      timeout        = 900
      variables = {
        LOG_LEVEL                        = var.log_level
        RDS_SECRET                       = aws_secretsmanager_secret.rds_admin_login.name
        RDS_PROXY_HOST                   = aws_db_proxy.rds_proxy.endpoint
        CMR_ENV                          = "PROD"
        MIGRATION_STREAM_COMPILER_LAMBDA = "${var.DEPLOY_NAME}-gapMigrationStreamMessageCompiler"
        TOLERANCE_TABLE_NAME             = aws_dynamodb_table.tolerance_table.name
        LAUNCHPAD_PASSPHRASE_SECRET_ARN  = var.launchpad_passphrase_secret_arn
        LAUNCHPAD_PFX_S3_BUCKET          = var.launchpad_pfx_s3_bucket
        LAUNCHPAD_PFX_S3_KEY             = var.launchpad_pfx_s3_key
        LAUNCHPAD_TOKEN_ENDPOINT         = var.launchpad_token_endpoint
      }
    }
    getTimeGaps = {
      is_api_handler = true
      timeout        = 30
      memory_size    = 256
      variables = {
        LOG_LEVEL           = var.log_level
        RDS_SECRET          = aws_secretsmanager_secret.rds_admin_login.name
        RDS_PROXY_HOST      = aws_db_proxy.rds_proxy.endpoint
        CMR_ENV             = "PROD"
        TOLERANCE_TABLE     = aws_dynamodb_table.tolerance_table.name
        GAP_RESPONSE_BUCKET = aws_s3_bucket.gap_response_bucket.id
      }
    }
    getGapReport = {
      is_api_handler = true
      variables = {
        LOG_LEVEL         = var.log_level
        GAP_REPORT_BUCKET = aws_s3_bucket.gap_report_bucket.id
      }
    }
  }

  # Filter functions that have dependency archives
  functions_with_deps = {
    for k, v in local.gap_functions : k => v
    if fileexists("${path.module}/artifacts/layers/${k}-deps.zip")
  }

  # List of functions that need API Gateway permissions
  api_functions = [
    for name, config in local.gap_functions : name
    if lookup(config, "is_api_handler", false)
  ]

  openapi_template_vars = {
    DEPLOY_NAME = var.DEPLOY_NAME
    enable_authorizer  = var.enable_authorizer
    authorizer_arn     = var.enable_authorizer ? aws_lambda_function.authorizer[0].arn : ""
    region = local.region
    lambda_invoke_arns = {
      for func_name in local.api_functions :
      func_name => aws_lambda_function.gap_functions[func_name].invoke_arn
    }
  }

}
