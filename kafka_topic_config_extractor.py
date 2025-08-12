#!/usr/bin/env python3
"""
Kafka Topic Configuration Extractor

This script connects to a Kafka cluster, retrieves configuration for all topics,
and saves the information to a JSON file.
"""

import json
import logging
import argparse
import sys
from datetime import datetime
from typing import Dict, List, Any
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.admin.config_resource import ConfigResource, ConfigResourceType
from kafka import KafkaConsumer
from kafka.errors import KafkaError


class KafkaTopicConfigExtractor:
    """Class to extract Kafka topic configurations and save to JSON."""
    
    def __init__(self, bootstrap_servers: str):
        """
        Initialize the Kafka Topic Config Extractor.
        
        Args:
            bootstrap_servers (str): Comma-separated list of Kafka brokers
        """
        self.bootstrap_servers = bootstrap_servers
        self.admin_client = None
        self.setup_logging()
    
    def setup_logging(self):
        """Setup logging configuration."""
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s - %(levelname)s - %(message)s'
        )
        self.logger = logging.getLogger(__name__)
    
    def connect(self):
        """Establish connection to Kafka cluster."""
        try:
            self.admin_client = KafkaAdminClient(
                bootstrap_servers=self.bootstrap_servers,
                client_id='topic_config_extractor'
            )
            self.logger.info(f"Connected to Kafka cluster at {self.bootstrap_servers}")
            return True
        except Exception as e:
            self.logger.error(f"Failed to connect to Kafka cluster: {e}")
            return False
    
    def get_all_topics(self) -> List[str]:
        """
        Retrieve all topic names from the Kafka cluster.
        
        Returns:
            List[str]: List of topic names
        """
        try:
            # Get metadata for all topics
            consumer = KafkaConsumer(bootstrap_servers=self.bootstrap_servers)
            topics = consumer.topics()
            consumer.close()
            
            # Filter out internal topics (starting with '__')
            user_topics = [topic for topic in topics if not topic.startswith('__')]
            self.logger.info(f"Found {len(user_topics)} user topics")
            return user_topics
        except Exception as e:
            self.logger.error(f"Failed to retrieve topics: {e}")
            return []
    
    def get_topic_configurations(self, topics: List[str]) -> Dict[str, Any]:
        """
        Retrieve configurations for all specified topics.
        
        Args:
            topics (List[str]): List of topic names
            
        Returns:
            Dict[str, Any]: Dictionary containing topic configurations
        """
        try:
            # Create ConfigResource objects for each topic
            resources = [
                ConfigResource(ConfigResourceType.TOPIC, topic) 
                for topic in topics
            ]
            
            # Describe configurations
            configs = self.admin_client.describe_configs(config_resources=resources)
            
            topic_configs = {}
            for resource, config_response in configs.items():
                topic_name = resource.name
                config_dict = {}
                
                # Extract configuration entries
                for config_entry in config_response.configs:
                    config_dict[config_entry.name] = {
                        'value': config_entry.value,
                        'is_default': config_entry.is_default,
                        'is_read_only': config_entry.is_read_only,
                        'is_sensitive': config_entry.is_sensitive,
                        'source': config_entry.source.name if config_entry.source else None
                    }
                
                topic_configs[topic_name] = config_dict
            
            self.logger.info(f"Retrieved configurations for {len(topic_configs)} topics")
            return topic_configs
            
        except Exception as e:
            self.logger.error(f"Failed to retrieve topic configurations: {e}")
            return {}
    
    def get_topic_metadata(self, topics: List[str]) -> Dict[str, Any]:
        """
        Retrieve additional metadata for topics (partitions, replicas).
        
        Args:
            topics (List[str]): List of topic names
            
        Returns:
            Dict[str, Any]: Dictionary containing topic metadata
        """
        try:
            consumer = KafkaConsumer(bootstrap_servers=self.bootstrap_servers)
            metadata = {}
            
            for topic in topics:
                try:
                    partitions = consumer.partitions_for_topic(topic)
                    if partitions:
                        metadata[topic] = {
                            'partition_count': len(partitions),
                            'partitions': list(partitions)
                        }
                except Exception as e:
                    self.logger.warning(f"Could not get metadata for topic {topic}: {e}")
                    metadata[topic] = {
                        'partition_count': 0,
                        'partitions': []
                    }
            
            consumer.close()
            return metadata
            
        except Exception as e:
            self.logger.error(f"Failed to retrieve topic metadata: {e}")
            return {}
    
    def extract_all_configurations(self) -> Dict[str, Any]:
        """
        Extract all topic configurations and metadata.
        
        Returns:
            Dict[str, Any]: Complete configuration data
        """
        if not self.connect():
            return {}
        
        # Get all topics
        topics = self.get_all_topics()
        if not topics:
            self.logger.warning("No topics found")
            return {}
        
        # Get configurations and metadata
        configurations = self.get_topic_configurations(topics)
        metadata = self.get_topic_metadata(topics)
        
        # Combine data
        combined_data = {
            'extraction_info': {
                'timestamp': datetime.now().isoformat(),
                'kafka_cluster': self.bootstrap_servers,
                'total_topics': len(topics),
                'topics_configured': len(configurations)
            },
            'topics': {}
        }
        
        for topic in topics:
            combined_data['topics'][topic] = {
                'configuration': configurations.get(topic, {}),
                'metadata': metadata.get(topic, {})
            }
        
        return combined_data
    
    def save_to_json(self, data: Dict[str, Any], filename: str = None) -> bool:
        """
        Save configuration data to a JSON file.
        
        Args:
            data (Dict[str, Any]): Configuration data to save
            filename (str): Output filename (optional)
            
        Returns:
            bool: True if successful, False otherwise
        """
        if filename is None:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"kafka_topic_configs_{timestamp}.json"
        
        try:
            with open(filename, 'w', encoding='utf-8') as f:
                json.dump(data, f, indent=2, ensure_ascii=False)
            
            self.logger.info(f"Configuration data saved to {filename}")
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to save data to {filename}: {e}")
            return False


def main():
    """Main function to run the Kafka topic configuration extractor."""
    parser = argparse.ArgumentParser(
        description='Extract Kafka topic configurations and save to JSON'
    )
    parser.add_argument(
        '--bootstrap-servers',
        default='localhost:9092',
        help='Kafka bootstrap servers (default: localhost:9092)'
    )
    parser.add_argument(
        '--output-file',
        help='Output JSON filename (default: auto-generated with timestamp)'
    )
    parser.add_argument(
        '--verbose',
        action='store_true',
        help='Enable verbose logging'
    )
    
    args = parser.parse_args()
    
    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)
    
    # Create extractor and run
    extractor = KafkaTopicConfigExtractor(args.bootstrap_servers)
    
    print(f"Connecting to Kafka cluster: {args.bootstrap_servers}")
    config_data = extractor.extract_all_configurations()
    
    if config_data:
        success = extractor.save_to_json(config_data, args.output_file)
        if success:
            topics_count = config_data['extraction_info']['total_topics']
            output_file = args.output_file or f"kafka_topic_configs_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
            print(f"✓ Successfully extracted configurations for {topics_count} topics")
            print(f"✓ Data saved to: {output_file}")
        else:
            print("✗ Failed to save configuration data")
            sys.exit(1)
    else:
        print("✗ Failed to extract topic configurations")
        sys.exit(1)


if __name__ == "__main__":
    main() 