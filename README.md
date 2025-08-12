# Kafka Topic Configuration Extractor

A Python program that connects to a Kafka cluster, retrieves configuration for all topics, and saves the information to a JSON file.

## Features

- ✅ Connects to any Kafka cluster (local, remote, cloud)
- ✅ Extracts all topic configurations including custom settings
- ✅ Retrieves topic metadata (partition count, etc.)
- ✅ Filters out internal Kafka topics
- ✅ Saves data in well-structured JSON format
- ✅ Command-line interface with configurable options
- ✅ Comprehensive logging and error handling
- ✅ Timestamp-based file naming

## Installation

1. Clone or download the files to your local directory
2. Install the required dependencies:

```bash
pip install -r requirements.txt
```

## Usage

### Basic Usage

Extract configurations from a local Kafka instance:

```bash
python kafka_topic_config_extractor.py
```

### Advanced Usage

Specify custom Kafka brokers and output file:

```bash
python kafka_topic_config_extractor.py --bootstrap-servers "kafka1:9092,kafka2:9092" --output-file my_configs.json
```

Enable verbose logging:

```bash
python kafka_topic_config_extractor.py --bootstrap-servers "localhost:9092" --verbose
```

### Command Line Options

- `--bootstrap-servers`: Kafka bootstrap servers (default: localhost:9092)
- `--output-file`: Output JSON filename (default: auto-generated with timestamp)
- `--verbose`: Enable verbose logging

## Output Format

The program generates a JSON file with the following structure:

```json
{
  "extraction_info": {
    "timestamp": "2024-01-15T10:30:45.123456",
    "kafka_cluster": "localhost:9092",
    "total_topics": 5,
    "topics_configured": 5
  },
  "topics": {
    "my-topic": {
      "configuration": {
        "cleanup.policy": {
          "value": "delete",
          "is_default": true,
          "is_read_only": false,
          "is_sensitive": false,
          "source": "DEFAULT_CONFIG"
        },
        "compression.type": {
          "value": "producer",
          "is_default": true,
          "is_read_only": false,
          "is_sensitive": false,
          "source": "DEFAULT_CONFIG"
        }
      },
      "metadata": {
        "partition_count": 3,
        "partitions": [0, 1, 2]
      }
    }
  }
}
```

## Configuration Details

For each topic, the extractor captures:

### Topic Configuration
- **Configuration Key**: The name of the configuration property
- **Value**: Current value of the property
- **is_default**: Whether this is the default value
- **is_read_only**: Whether the property can be modified
- **is_sensitive**: Whether the property contains sensitive information
- **source**: Where the configuration value comes from

### Topic Metadata
- **partition_count**: Number of partitions for the topic
- **partitions**: List of partition numbers

## Examples

### Example 1: Local Development

```python
from kafka_topic_config_extractor import KafkaTopicConfigExtractor

extractor = KafkaTopicConfigExtractor('localhost:9092')
config_data = extractor.extract_all_configurations()
extractor.save_to_json(config_data, 'dev_configs.json')
```

### Example 2: Production Cluster

```bash
python kafka_topic_config_extractor.py \
  --bootstrap-servers "prod-kafka1:9092,prod-kafka2:9092,prod-kafka3:9092" \
  --output-file "prod_kafka_configs_$(date +%Y%m%d).json" \
  --verbose
```

## Troubleshooting

### Common Issues

1. **Connection refused**: Ensure Kafka is running and accessible at the specified address
2. **Authentication errors**: For secured clusters, you may need to modify the code to include authentication
3. **No topics found**: Check if you have the necessary permissions to list topics

### For Secured Kafka Clusters

If your Kafka cluster requires authentication (SASL/SSL), you'll need to modify the `KafkaAdminClient` and `KafkaConsumer` initialization to include security configurations:

```python
# Example for SASL_PLAINTEXT
admin_client = KafkaAdminClient(
    bootstrap_servers=self.bootstrap_servers,
    security_protocol='SASL_PLAINTEXT',
    sasl_mechanism='PLAIN',
    sasl_plain_username='your_username',
    sasl_plain_password='your_password'
)
```

## Dependencies

- `kafka-python`: Python client for Apache Kafka
- `typing-extensions`: Backport of the standard library typing module

## Requirements

- Python 3.7+
- Access to a Kafka cluster
- Network connectivity to Kafka brokers

## Files Description

- `kafka_topic_config_extractor.py`: Main program
- `config_example.py`: Usage examples
- `requirements.txt`: Python dependencies
- `README.md`: This documentation file

## License

This project is open source. Feel free to modify and distribute as needed. 