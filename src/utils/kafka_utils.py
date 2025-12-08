from kafka import KafkaAdminClient
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError
import logging

class KafkaUtils:
    def __init__(self, bootstrap_servers):
        self.admin_client = KafkaAdminClient(
            bootstrap_servers=bootstrap_servers,
            client_id='crypto_sentiment_admin'
        )
    
    def create_topics(self, topics):
        """Create Kafka topics if they don't exist"""
        topic_list = []
        for topic_name in topics:
            topic_list.append(
                NewTopic(
                    name=topic_name,
                    num_partitions=3,
                    replication_factor=1
                )
            )
        
        try:
            self.admin_client.create_topics(new_topics=topic_list, validate_only=False)
            logging.info(f"Created topics: {topics}")
        except TopicAlreadyExistsError:
            logging.info("Topics already exist")
        except Exception as e:
            logging.error(f"Error creating topics: {e}")
    
    def close(self):
        self.admin_client.close()