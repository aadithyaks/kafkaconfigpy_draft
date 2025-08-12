#!/usr/bin/env python3
"""
Example configuration file for Kafka Topic Configuration Extractor

This file shows how to use the extractor with different Kafka setups.
"""

from kafka_topic_config_extractor import KafkaTopicConfigExtractor

# Example 1: Simple local Kafka setup
def extract_local_kafka():
    """Extract from local Kafka instance."""
    extractor = KafkaTopicConfigExtractor('localhost:9092')
    config_data = extractor.extract_all_configurations()
    if config_data:
        extractor.save_to_json(config_data, 'local_kafka_configs.json')
        return True
    return False

# Example 2: Remote Kafka cluster
def extract_remote_kafka():
    """Extract from remote Kafka cluster."""
    bootstrap_servers = 'kafka1.example.com:9092,kafka2.example.com:9092,kafka3.example.com:9092'
    extractor = KafkaTopicConfigExtractor(bootstrap_servers)
    config_data = extractor.extract_all_configurations()
    if config_data:
        extractor.save_to_json(config_data, 'remote_kafka_configs.json')
        return True
    return False

# Example 3: Confluent Cloud or other cloud providers
def extract_cloud_kafka():
    """Extract from cloud Kafka (requires additional authentication)."""
    # Note: For cloud providers like Confluent Cloud, you'll need to modify
    # the KafkaTopicConfigExtractor class to include SSL and SASL authentication
    bootstrap_servers = 'your-cluster.kafka.cloud-provider.com:9092'
    extractor = KafkaTopicConfigExtractor(bootstrap_servers)
    config_data = extractor.extract_all_configurations()
    if config_data:
        extractor.save_to_json(config_data, 'cloud_kafka_configs.json')
        return True
    return False

if __name__ == "__main__":
    print("Running local Kafka extraction example...")
    success = extract_local_kafka()
    if success:
        print("✓ Local Kafka extraction completed successfully")
    else:
        print("✗ Local Kafka extraction failed") 