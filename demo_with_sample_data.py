#!/usr/bin/env python3
"""
Demo script for Kafka Topic Configuration Extractor

This script simulates the extraction process and generates a sample JSON file
to demonstrate the expected output format.
"""

import json
import sys
from datetime import datetime
from typing import Dict, Any


def generate_sample_topic_config(topic_name: str, partition_count: int = 3) -> Dict[str, Any]:
    """Generate realistic sample topic configuration."""
    return {
        "configuration": {
            "cleanup.policy": {
                "value": "delete",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "compression.type": {
                "value": "producer",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "delete.retention.ms": {
                "value": "86400000",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "file.delete.delay.ms": {
                "value": "60000",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "flush.messages": {
                "value": "9223372036854775807",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "flush.ms": {
                "value": "9223372036854775807",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "follower.replication.throttled.replicas": {
                "value": "",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "index.interval.bytes": {
                "value": "4096",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "leader.replication.throttled.replicas": {
                "value": "",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "max.message.bytes": {
                "value": "1048588",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "message.format.version": {
                "value": "3.0-IV1",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "message.timestamp.difference.max.ms": {
                "value": "9223372036854775807",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "message.timestamp.type": {
                "value": "CreateTime",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "min.cleanable.dirty.ratio": {
                "value": "0.5",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "min.compaction.lag.ms": {
                "value": "0",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "min.insync.replicas": {
                "value": "1",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "preallocate": {
                "value": "false",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "retention.bytes": {
                "value": "-1",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "retention.ms": {
                "value": "604800000",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "segment.bytes": {
                "value": "1073741824",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "segment.index.bytes": {
                "value": "10485760",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "segment.jitter.ms": {
                "value": "0",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "segment.ms": {
                "value": "604800000",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            },
            "unclean.leader.election.enable": {
                "value": "false",
                "is_default": True,
                "is_read_only": False,
                "is_sensitive": False,
                "source": "DEFAULT_CONFIG"
            }
        },
        "metadata": {
            "partition_count": partition_count,
            "partitions": list(range(partition_count))
        }
    }


def create_sample_configurations() -> Dict[str, Any]:
    """Create a comprehensive sample configuration set."""
    
    # Sample topics with different characteristics
    sample_topics = {
        "user-events": generate_sample_topic_config("user-events", 6),
        "payment-transactions": generate_sample_topic_config("payment-transactions", 12),
        "order-processing": generate_sample_topic_config("order-processing", 3),
        "inventory-updates": generate_sample_topic_config("inventory-updates", 4),
        "audit-logs": generate_sample_topic_config("audit-logs", 1),
    }
    
    # Customize some configurations for realistic variety
    
    # user-events: High retention for analytics
    sample_topics["user-events"]["configuration"]["retention.ms"]["value"] = "2592000000"  # 30 days
    sample_topics["user-events"]["configuration"]["retention.ms"]["is_default"] = False
    sample_topics["user-events"]["configuration"]["retention.ms"]["source"] = "DYNAMIC_TOPIC_CONFIG"
    
    # payment-transactions: Compacted topic for latest state
    sample_topics["payment-transactions"]["configuration"]["cleanup.policy"]["value"] = "compact"
    sample_topics["payment-transactions"]["configuration"]["cleanup.policy"]["is_default"] = False
    sample_topics["payment-transactions"]["configuration"]["cleanup.policy"]["source"] = "DYNAMIC_TOPIC_CONFIG"
    sample_topics["payment-transactions"]["configuration"]["min.insync.replicas"]["value"] = "2"
    sample_topics["payment-transactions"]["configuration"]["min.insync.replicas"]["is_default"] = False
    
    # audit-logs: Long retention, compressed
    sample_topics["audit-logs"]["configuration"]["retention.ms"]["value"] = "31536000000"  # 1 year
    sample_topics["audit-logs"]["configuration"]["retention.ms"]["is_default"] = False
    sample_topics["audit-logs"]["configuration"]["compression.type"]["value"] = "gzip"
    sample_topics["audit-logs"]["configuration"]["compression.type"]["is_default"] = False
    sample_topics["audit-logs"]["configuration"]["compression.type"]["source"] = "DYNAMIC_TOPIC_CONFIG"
    
    # Create the complete data structure
    extraction_data = {
        "extraction_info": {
            "timestamp": datetime.now().isoformat(),
            "kafka_cluster": "demo-kafka-cluster:9092",
            "total_topics": len(sample_topics),
            "topics_configured": len(sample_topics),
            "status": "success",
            "note": "This is sample data generated for demonstration purposes"
        },
        "topics": sample_topics
    }
    
    return extraction_data


def save_sample_json(data: Dict[str, Any], filename: str = "sample_kafka_topic_configs.json") -> bool:
    """Save the sample data to a JSON file."""
    try:
        with open(filename, 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=2, ensure_ascii=False, sort_keys=True)
        
        return True
    except Exception as e:
        print(f"Error saving sample data: {e}")
        return False


def print_summary(data: Dict[str, Any]):
    """Print a summary of the extracted data."""
    extraction_info = data.get("extraction_info", {})
    topics = data.get("topics", {})
    
    print("=" * 60)
    print("🚀 KAFKA TOPIC CONFIGURATION EXTRACTION DEMO")
    print("=" * 60)
    print(f"📅 Timestamp: {extraction_info.get('timestamp')}")
    print(f"🖥️  Kafka Cluster: {extraction_info.get('kafka_cluster')}")
    print(f"📊 Total Topics: {extraction_info.get('total_topics')}")
    print(f"✅ Status: {extraction_info.get('status', '').upper()}")
    print()
    
    print("📋 TOPICS SUMMARY:")
    print("-" * 60)
    
    for topic_name, topic_data in topics.items():
        config = topic_data.get("configuration", {})
        metadata = topic_data.get("metadata", {})
        
        # Get key configuration values
        cleanup_policy = config.get("cleanup.policy", {}).get("value", "unknown")
        retention_ms = config.get("retention.ms", {}).get("value", "unknown")
        compression = config.get("compression.type", {}).get("value", "unknown")
        partition_count = metadata.get("partition_count", 0)
        
        # Convert retention from ms to human readable
        if retention_ms != "unknown" and retention_ms.isdigit():
            retention_days = int(retention_ms) // (1000 * 60 * 60 * 24)
            retention_display = f"{retention_days} days"
        else:
            retention_display = retention_ms
        
        print(f"🔹 {topic_name}")
        print(f"   Partitions: {partition_count}")
        print(f"   Cleanup Policy: {cleanup_policy}")
        print(f"   Retention: {retention_display}")
        print(f"   Compression: {compression}")
        print(f"   Total Config Items: {len(config)}")
        print()


def main():
    """Run the demo."""
    print("🎯 Generating sample Kafka topic configurations...")
    print("   (This simulates connecting to a Kafka cluster)")
    print()
    
    # Generate sample data
    sample_data = create_sample_configurations()
    
    # Save to JSON file
    filename = f"sample_kafka_configs_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    
    if save_sample_json(sample_data, filename):
        print(f"✅ Sample configuration saved to: {filename}")
        
        # Print summary
        print_summary(sample_data)
        
        # Show file size
        import os
        file_size = os.path.getsize(filename)
        print(f"📁 File size: {file_size:,} bytes")
        
        print("=" * 60)
        print("💡 To run with a real Kafka cluster, use:")
        print("   python kafka_topic_config_extractor.py --bootstrap-servers your-kafka:9092")
        print("=" * 60)
        
    else:
        print("❌ Failed to save sample configuration")
        sys.exit(1)


if __name__ == "__main__":
    main() 