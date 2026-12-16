/**
 * The environment variables this module uses, shown on the `/environment` page.
 * Set `secret: true` for a value that must never be shown.
 */
const env = [
  {
    key: 'REACTORY_QUEUE_PROVIDER',
    description: 'Queue provider to use when none is named: in-memory, bullmq or aws-sqs.',
    defaultValue: 'in-memory',
  },
  {
    key: 'REACTORY_QUEUE_BULLMQ_ENABLED',
    description: 'Set to true to turn on the BullMQ provider.',
    defaultValue: 'false',
  },
  {
    key: 'REACTORY_QUEUE_AWS_SQS_ENABLED',
    description: 'Set to true to turn on the AWS SQS provider.',
    defaultValue: 'false',
  },
  {
    key: 'DEFAULT_QUEUE_NAME',
    description: 'Queue used when none is named.',
    defaultValue: 'defaultQueue',
  },
  {
    key: 'HEALTH_CHECK_QUEUE_NAME',
    description: 'Queue used for health checks.',
    defaultValue: 'healthCheckQueue',
  },
  {
    key: 'DEFAULT_SQS_QUEUE_URL',
    description: 'URL of the default SQS queue.',
    defaultValue: 'https://sqs.default-region.amazonaws.com/123456789012/defaultQueue',
  },
  {
    key: 'HEALTH_CHECK_SQS_QUEUE_URL',
    description: 'URL of the SQS queue used for health checks.',
    defaultValue: 'https://sqs.default-region.amazonaws.com/123456789012/healthCheckQueue',
  },
  {
    key: 'SQS_QUEUE_CREATION_PROPAGATION_MS',
    description: 'Time in milliseconds to wait after a new SQS queue is created.',
    defaultValue: '1000',
  },
  {
    key: 'AWS_REGION',
    description: 'AWS region used by AWS services.',
    defaultValue: 'us-east-1',
  },
  {
    key: 'REACTORY_REDIS_HOST',
    description: 'Redis host name.',
    defaultValue: 'localhost',
  },
  {
    key: 'REACTORY_REDIS_PORT',
    description: 'Redis port.',
    defaultValue: '6379',
  },
  {
    key: 'REACTORY_REDIS_PASSWORD',
    description: 'Redis password.',
    secret: true,
  },
];

export default env;
