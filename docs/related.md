# Related projects

| Project | What it is | Next to this one |
|---|---|---|
| [moto](https://github.com/getmoto/moto) | mocks most AWS services in process, SNS included | broader; deliveries to its own SQS; a moto SQS client can be a target here ([migrating](migrating.md)) |
| [LocalStack](https://github.com/localstack/localstack) | AWS services in a container | needs Docker; an SQS client pointed at it can be a target here |
| [aws-sqs-simulator](https://github.com/phungmanhcuong/aws-sqs-simulator) | SQS in memory, checked against recordings of real SQS | the SQS target this project is tested with |
| [aws-lambda-simulator](https://github.com/phungmanhcuong/aws-lambda-simulator) | Lambda in memory, checked against recordings of real Lambda | the Lambda target this project is tested with |
| [mockkit](https://github.com/phungmanhcuong/mockkit) | AWS and HTTP stubs from JSON files in pytest | for answers you write yourself rather than a simulated service |
