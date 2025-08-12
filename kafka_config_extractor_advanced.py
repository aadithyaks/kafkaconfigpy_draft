#!/usr/bin/env python3
"""
Advanced Kafka Topic Configuration Extractor

Enhanced version with authentication support, better error handling,
and additional configuration options.
"""

import json
import logging
import argparse
import sys
import os
from datetime import datetime
from typing import Dict, List, Any, Optional
from kafka.admin import KafkaAdminClient
from kafka.admin.config_resource import ConfigResource, ConfigResourceType
from kafka import KafkaConsumer
from kafka.errors import KafkaError, AuthenticationError, BrokerNotAvailableError


class AdvancedKafkaTopicConfigExtractor:
    """Advanced class to extract Kafka topic configurations with authentication support."""
    
    def __init__(self, bootstrap_servers: str, security_config: Optional[Dict[str, Any]] = None):
        """
        Initialize the Advanced Kafka Topic Config Extractor.
        
        Args:
            bootstrap_servers (str): Comma-separated list of Kafka brokers
            security_config (dict): Security configuration for authentication
        """
        self.bootstrap_servers = bootstrap_servers
        self.security_config = security_config or {}
        self.admin_client = None
        self.setup_logging()
    
    def setup_logging(self):
        """Setup logging configuration."""
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s - %(levelname)s - %(message)s'
        )
        self.logger = logging.getLogger(__name__)
    
    def _build_client_config(self) -> Dict[str, Any]:
        """Build client configuration including security settings."""
        config = {
            'bootstrap_servers': self.bootstrap_servers,
            'client_id': 'advanced_topic_config_extractor'
        }
        
        # Add security configurations if provided
        if self.security_config:
            config.update(self.security_config)
            
        return config
    
    def connect(self) -> bool:
        """Establish connection to Kafka cluster with retry logic."""
        max_retries = 3
        for attempt in range(max_retries):
            try:
                config = self._build_client_config()
                self.admin_client = KafkaAdminClient(**config)
                
                # Test connection by listing topics
                metadata = self.admin_client.list_consumer_groups()
                self.logger.info(f"Connected to Kafka cluster at {self.bootstrap_servers}")
                return True
                
            except AuthenticationError as e:
                self.logger.error(f"Authentication failed: {e}")
                return False
            except BrokerNotAvailableError as e:
                self.logger.error(f"Broker not available: {e}")
                if attempt < max_retries - 1:
                    self.logger.info(f"Retrying connection (attempt {attempt + 2}/{max_retries})...")
                    continue
                return False
            except Exception as e:
                self.logger.error(f"Connection failed (attempt {attempt + 1}): {e}")
                if attempt < max_retries - 1:
                    continue
                return False
        
        return False
    
    def get_all_topics(self) -> List[str]:
        """
        Retrieve all topic names from the Kafka cluster.
        
        Returns:
            List[str]: List of topic names
        """
        try:
            config = self._build_client_config()
            consumer = KafkaConsumer(**config)
            topics = consumer.topics()
            consumer.close()
            
            # Filter out internal topics (starting with '__')
            user_topics = [topic for topic in topics if not topic.startswith('__')]
            self.logger.info(f"Found {len(user_topics)} user topics (filtered {len(topics) - len(user_topics)} internal topics)")
            return sorted(user_topics)
            
        except Exception as e:
            self.logger.error(f"Failed to retrieve topics: {e}")
            return []
    
    def get_topic_configurations(self, topics: List[str]) -> Dict[str, Any]:
        """
        Retrieve configurations for all specified topics with batch processing.
        
        Args:
            topics (List[str]): List of topic names
            
        Returns:
            Dict[str, Any]: Dictionary containing topic configurations
        """
        if not topics:
            return {}
            
        try:
            # Process topics in batches to avoid overwhelming the cluster
            batch_size = 50
            topic_configs = {}
            
            for i in range(0, len(topics), batch_size):
                batch = topics[i:i + batch_size]
                self.logger.info(f"Processing batch {i//batch_size + 1}: topics {i+1}-{min(i+batch_size, len(topics))}")
                
                # Create ConfigResource objects for each topic in batch
                resources = [
                    ConfigResource(ConfigResourceType.TOPIC, topic) 
                    for topic in batch
                ]
                
                # Describe configurations
                configs = self.admin_client.describe_configs(config_resources=resources)
                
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
            config = self._build_client_config()
            consumer = KafkaConsumer(**config)
            metadata = {}
            
            for topic in topics:
                try:
                    partitions = consumer.partitions_for_topic(topic)
                    if partitions:
                        # Get partition metadata
                        topic_metadata = consumer.list_consumer_group_offsets(group_id=None)
                        
                        metadata[topic] = {
                            'partition_count': len(partitions),
                            'partitions': sorted(list(partitions))
                        }
                    else:
                        metadata[topic] = {
                            'partition_count': 0,
                            'partitions': []
                        }
                except Exception as e:
                    self.logger.warning(f"Could not get metadata for topic {topic}: {e}")
                    metadata[topic] = {
                        'partition_count': 0,
                        'partitions': [],
                        'error': str(e)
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
            return {
                'extraction_info': {
                    'timestamp': datetime.now().isoformat(),
                    'kafka_cluster': self.bootstrap_servers,
                    'total_topics': 0,
                    'topics_configured': 0,
                    'status': 'no_topics_found'
                },
                'topics': {}
            }
        
        # Get configurations and metadata
        configurations = self.get_topic_configurations(topics)
        metadata = self.get_topic_metadata(topics)
        
        # Combine data
        combined_data = {
            'extraction_info': {
                'timestamp': datetime.now().isoformat(),
                'kafka_cluster': self.bootstrap_servers,
                'total_topics': len(topics),
                'topics_configured': len(configurations),
                'metadata_retrieved': len(metadata),
                'security_enabled': bool(self.security_config),
                'status': 'success'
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
        Save configuration data to a JSON file with backup.
        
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
            # Create backup if file exists
            if os.path.exists(filename):
                backup_name = f"{filename}.backup"
                os.rename(filename, backup_name)
                self.logger.info(f"Created backup: {backup_name}")
            
            with open(filename, 'w', encoding='utf-8') as f:
                json.dump(data, f, indent=2, ensure_ascii=False, sort_keys=True)
            
            # Verify file was written correctly
            file_size = os.path.getsize(filename)
            self.logger.info(f"Configuration data saved to {filename} ({file_size} bytes)")
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to save data to {filename}: {e}")
            return False


def load_security_config(config_file: str) -> Dict[str, Any]:
    """Load security configuration from JSON file."""
    try:
        with open(config_file, 'r') as f:
            config = json.load(f)
        return config
    except Exception as e:
        print(f"Error loading security config from {config_file}: {e}")
        return {}


def main():
    """Main function to run the advanced Kafka topic configuration extractor."""
    parser = argparse.ArgumentParser(
        description='Advanced Kafka topic configuration extractor with authentication support'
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
        '--security-config',
        help='JSON file containing security configuration'
    )
    parser.add_argument(
        '--verbose',
        action='store_true',
        help='Enable verbose logging'
    )
    parser.add_argument(
        '--ssl',
        action='store_true',
        help='Enable SSL (requires additional SSL configuration)'
    )
    parser.add_argument(
        '--sasl-username',
        help='SASL username for authentication'
    )
    parser.add_argument(
        '--sasl-password',
        help='SASL password for authentication'
    )
    
    args = parser.parse_args()
    
    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)
    
    # Build security configuration
    security_config = {}
    
    if args.security_config:
        security_config = load_security_config(args.security_config)
    
    if args.ssl:
        security_config['security_protocol'] = 'SSL'
    
    if args.sasl_username and args.sasl_password:
        security_config.update({
            'security_protocol': 'SASL_PLAINTEXT',
            'sasl_mechanism': 'PLAIN',
            'sasl_plain_username': args.sasl_username,
            'sasl_plain_password': args.sasl_password
        })
    
    # Create extractor and run
    extractor = AdvancedKafkaTopicConfigExtractor(args.bootstrap_servers, security_config)
    
    print(f"Connecting to Kafka cluster: {args.bootstrap_servers}")
    if security_config:
        print("Using security configuration")
    
    config_data = extractor.extract_all_configurations()
    
    if config_data and config_data.get('extraction_info', {}).get('status') == 'success':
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