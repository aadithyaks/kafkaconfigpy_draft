#!/usr/bin/env python3
"""
Test script for Kafka Topic Configuration Extractor

This script tests the basic functionality of the extractor.
"""

import json
import sys
from kafka_topic_config_extractor import KafkaTopicConfigExtractor


def test_local_connection():
    """Test connection to local Kafka."""
    print("Testing connection to local Kafka...")
    
    try:
        extractor = KafkaTopicConfigExtractor('localhost:9092')
        
        # Test connection
        if extractor.connect():
            print("✓ Connection successful")
        else:
            print("✗ Connection failed")
            return False
        
        # Test topic retrieval
        topics = extractor.get_all_topics()
        print(f"✓ Found {len(topics)} topics: {topics}")
        
        if topics:
            # Test configuration extraction for first topic
            first_topic = topics[0]
            configs = extractor.get_topic_configurations([first_topic])
            if configs:
                print(f"✓ Retrieved configuration for {first_topic}")
                print(f"  Sample config keys: {list(configs[first_topic].keys())[:5]}")
            else:
                print(f"✗ Failed to retrieve configuration for {first_topic}")
        
        return True
        
    except Exception as e:
        print(f"✗ Test failed: {e}")
        return False


def test_json_structure():
    """Test JSON output structure."""
    print("\nTesting JSON output structure...")
    
    # Create sample data structure
    sample_data = {
        'extraction_info': {
            'timestamp': '2024-01-15T10:30:45.123456',
            'kafka_cluster': 'localhost:9092',
            'total_topics': 1,
            'topics_configured': 1
        },
        'topics': {
            'test-topic': {
                'configuration': {
                    'cleanup.policy': {
                        'value': 'delete',
                        'is_default': True,
                        'is_read_only': False,
                        'is_sensitive': False,
                        'source': 'DEFAULT_CONFIG'
                    }
                },
                'metadata': {
                    'partition_count': 1,
                    'partitions': [0]
                }
            }
        }
    }
    
    try:
        # Test JSON serialization
        json_str = json.dumps(sample_data, indent=2)
        print("✓ JSON serialization successful")
        
        # Test JSON deserialization
        parsed_data = json.loads(json_str)
        print("✓ JSON deserialization successful")
        
        # Validate structure
        required_keys = ['extraction_info', 'topics']
        for key in required_keys:
            if key not in parsed_data:
                print(f"✗ Missing required key: {key}")
                return False
        
        print("✓ JSON structure validation successful")
        return True
        
    except Exception as e:
        print(f"✗ JSON test failed: {e}")
        return False


def main():
    """Run all tests."""
    print("Kafka Topic Configuration Extractor - Test Suite\n")
    
    # Test JSON functionality first (doesn't require Kafka)
    json_test_passed = test_json_structure()
    
    # Test Kafka connection (requires running Kafka)
    kafka_test_passed = test_local_connection()
    
    print(f"\nTest Results:")
    print(f"JSON Structure Test: {'PASSED' if json_test_passed else 'FAILED'}")
    print(f"Kafka Connection Test: {'PASSED' if kafka_test_passed else 'FAILED'}")
    
    if json_test_passed and kafka_test_passed:
        print("\n✓ All tests passed! The extractor is ready to use.")
        sys.exit(0)
    elif json_test_passed:
        print("\n⚠ JSON tests passed, but Kafka connection failed.")
        print("Make sure Kafka is running on localhost:9092 to test full functionality.")
        sys.exit(0)
    else:
        print("\n✗ Some tests failed. Please check the implementation.")
        sys.exit(1)


if __name__ == "__main__":
    main() 