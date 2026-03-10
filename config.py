# Confluent Cloud Configuration
# Fill in your credentials from confluent.cloud after creating a free account

# Kafka Bootstrap Server URL (from Cluster > Clients > Python)
# Example: 'pkc-xxxxx.us-east1.confluent.cloud:9092'
BOOTSTRAP_SERVERS = 'YOUR_BOOTSTRAP_SERVER:9092'

# API Key (from Infrastructure > API Keys)
# Example: 'YOUR_API_KEY'
API_KEY = 'YOUR_API_KEY'

# API Secret (from Infrastructure > API Keys)
# Example: 'YOUR_API_SECRET'
API_SECRET = 'YOUR_API_SECRET'

# Security Protocol (use 'SASL_SSL' for Confluent Cloud)
SECURITY_PROTOCOL = 'SASL_SSL'

# SASL Mechanism (use 'PLAIN' for Confluent Cloud)
SASL_MECHANISM = 'PLAIN'

# Topic name
TOPIC = 'order-events'

