"""
YouTube Analytics - Kafka Event Producer
Generates YouTube-style clickstream events and publishes to Kafka topics
"""

import json
import time
import random
from datetime import datetime, timedelta
from typing import Dict, List
from kafka import KafkaProducer
from kafka.errors import KafkaError
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class YouTubeEventProducer:
    """Producer for YouTube-style engagement events"""
    
    def __init__(self, bootstrap_servers: str = 'localhost:9092'):
        """
        Initialize Kafka producer
        
        Args:
            bootstrap_servers: Kafka broker addresses
        """
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            acks='all',  # Wait for all replicas
            retries=3,
            max_in_flight_requests_per_connection=1,
            enable_idempotence=True
        )
        self.topics = {
            'impressions': 'video_impressions',
            'engagement': 'video_engagement_events',
            'subscriptions': 'subscription_events'
        }
        
        # Sample data pools
        self.video_ids = [f'video_{i:06d}' for i in range(1, 1001)]
        self.user_ids = [f'user_{i:06d}' for i in range(1, 10001)]
        self.devices = ['mobile', 'desktop', 'smart_tv', 'tablet']
        self.sources = ['search', 'homepage', 'recommendations', 'trending', 'channel']
        self.video_lengths = [30, 60, 120, 300, 600, 1200, 1800, 3600]  # seconds
        
    def generate_impression_event(self) -> Dict:
        """
        Generate a video impression event
        
        Returns:
            Dictionary containing impression event data
        """
        video_id = random.choice(self.video_ids)
        user_id = random.choice(self.user_ids)
        
        return {
            'event_type': 'impression',
            'user_id': user_id,
            'video_id': video_id,
            'timestamp': datetime.utcnow().isoformat() + 'Z',
            'source': random.choice(self.sources),
            'device': random.choice(self.devices),
            'position': random.randint(1, 20),  # Position in feed
            'session_id': f'session_{random.randint(100000, 999999)}'
        }
    
    def generate_video_click_event(self, impression: Dict = None) -> Dict:
        """
        Generate a video click event
        
        Args:
            impression: Optional impression event that triggered the click
            
        Returns:
            Dictionary containing click event data
        """
        if impression:
            user_id = impression['user_id']
            video_id = impression['video_id']
            source = impression['source']
            device = impression['device']
            session_id = impression['session_id']
        else:
            user_id = random.choice(self.user_ids)
            video_id = random.choice(self.video_ids)
            source = random.choice(self.sources)
            device = random.choice(self.devices)
            session_id = f'session_{random.randint(100000, 999999)}'
        
        return {
            'event_type': 'video_click',
            'user_id': user_id,
            'video_id': video_id,
            'timestamp': datetime.utcnow().isoformat() + 'Z',
            'source': source,
            'device': device,
            'session_id': session_id,
            'click_position': random.randint(1, 20)
        }
    
    def generate_watch_start_event(self, click: Dict = None) -> Dict:
        """
        Generate a watch start event
        
        Args:
            click: Optional click event that triggered the watch
            
        Returns:
            Dictionary containing watch start event data
        """
        if click:
            user_id = click['user_id']
            video_id = click['video_id']
            source = click['source']
            device = click['device']
            session_id = click['session_id']
        else:
            user_id = random.choice(self.user_ids)
            video_id = random.choice(self.video_ids)
            source = random.choice(self.sources)
            device = random.choice(self.devices)
            session_id = f'session_{random.randint(100000, 999999)}'
        
        video_length = random.choice(self.video_lengths)
        
        return {
            'event_type': 'watch_start',
            'user_id': user_id,
            'video_id': video_id,
            'timestamp': datetime.utcnow().isoformat() + 'Z',
            'source': source,
            'device': device,
            'session_id': session_id,
            'video_length_sec': video_length,
            'watch_time_sec': 0
        }
    
    def generate_watch_progress_event(self, watch_start: Dict) -> Dict:
        """
        Generate a watch progress event
        
        Args:
            watch_start: Watch start event
            
        Returns:
            Dictionary containing watch progress event data
        """
        video_length = watch_start['video_length_sec']
        # Simulate progress: 10%, 25%, 50%, 75%, 90%
        progress_points = [0.1, 0.25, 0.5, 0.75, 0.9]
        progress = random.choice(progress_points)
        watch_time = int(video_length * progress)
        
        return {
            'event_type': 'watch_progress',
            'user_id': watch_start['user_id'],
            'video_id': watch_start['video_id'],
            'timestamp': datetime.utcnow().isoformat() + 'Z',
            'source': watch_start['source'],
            'device': watch_start['device'],
            'session_id': watch_start['session_id'],
            'video_length_sec': video_length,
            'watch_time_sec': watch_time,
            'progress_percentage': progress * 100
        }
    
    def generate_watch_complete_event(self, watch_start: Dict) -> Dict:
        """
        Generate a watch complete event
        
        Args:
            watch_start: Watch start event
            
        Returns:
            Dictionary containing watch complete event data
        """
        video_length = watch_start['video_length_sec']
        # 80% of users watch full video, 20% watch slightly less
        watch_time = video_length if random.random() > 0.2 else int(video_length * 0.95)
        
        return {
            'event_type': 'watch_complete',
            'user_id': watch_start['user_id'],
            'video_id': watch_start['video_id'],
            'timestamp': datetime.utcnow().isoformat() + 'Z',
            'source': watch_start['source'],
            'device': watch_start['device'],
            'session_id': watch_start['session_id'],
            'video_length_sec': video_length,
            'watch_time_sec': watch_time,
            'completion_percentage': (watch_time / video_length) * 100
        }
    
    def generate_engagement_event(self, watch_start: Dict, engagement_type: str) -> Dict:
        """
        Generate engagement events (like, comment, subscribe)
        
        Args:
            watch_start: Watch start event
            engagement_type: Type of engagement (like, comment, subscribe)
            
        Returns:
            Dictionary containing engagement event data
        """
        base_event = {
            'event_type': engagement_type,
            'user_id': watch_start['user_id'],
            'video_id': watch_start['video_id'],
            'timestamp': datetime.utcnow().isoformat() + 'Z',
            'source': watch_start['source'],
            'device': watch_start['device'],
            'session_id': watch_start['session_id']
        }
        
        if engagement_type == 'comment':
            base_event['comment_text'] = f'Comment from {watch_start["user_id"]}'
            base_event['comment_length'] = random.randint(10, 200)
        
        return base_event
    
    def publish_impression(self, event: Dict) -> None:
        """Publish impression event to Kafka"""
        try:
            future = self.producer.send(
                self.topics['impressions'],
                key=event['user_id'],
                value=event
            )
            future.get(timeout=10)
            logger.debug(f"Published impression: {event['video_id']}")
        except KafkaError as e:
            logger.error(f"Failed to publish impression: {e}")
    
    def publish_engagement(self, event: Dict) -> None:
        """Publish engagement event to Kafka"""
        try:
            future = self.producer.send(
                self.topics['engagement'],
                key=f"{event['user_id']}_{event['video_id']}",
                value=event
            )
            future.get(timeout=10)
            logger.debug(f"Published engagement: {event['event_type']}")
        except KafkaError as e:
            logger.error(f"Failed to publish engagement: {e}")
    
    def publish_subscription(self, event: Dict) -> None:
        """Publish subscription event to Kafka"""
        try:
            future = self.producer.send(
                self.topics['subscriptions'],
                key=event['user_id'],
                value=event
            )
            future.get(timeout=10)
            logger.debug(f"Published subscription: {event['video_id']}")
        except KafkaError as e:
            logger.error(f"Failed to publish subscription: {e}")
    
    def simulate_user_journey(self, num_journeys: int = 100) -> None:
        """
        Simulate complete user journeys through the funnel
        
        Args:
            num_journeys: Number of user journeys to simulate
        """
        logger.info(f"Starting simulation of {num_journeys} user journeys...")
        
        for i in range(num_journeys):
            try:
                # Step 1: Impression
                impression = self.generate_impression_event()
                self.publish_impression(impression)
                time.sleep(0.1)
                
                # 60% click-through rate
                if random.random() < 0.6:
                    click = self.generate_video_click_event(impression)
                    self.publish_engagement(click)
                    time.sleep(0.1)
                    
                    # 80% of clicks result in watch start
                    if random.random() < 0.8:
                        watch_start = self.generate_watch_start_event(click)
                        self.publish_engagement(watch_start)
                        time.sleep(0.1)
                        
                        # Watch progress events (30% chance at each milestone)
                        if random.random() < 0.3:
                            progress = self.generate_watch_progress_event(watch_start)
                            self.publish_engagement(progress)
                            time.sleep(0.1)
                        
                        # 50% completion rate
                        if random.random() < 0.5:
                            complete = self.generate_watch_complete_event(watch_start)
                            self.publish_engagement(complete)
                            time.sleep(0.1)
                            
                            # Post-watch engagement
                            if random.random() < 0.3:
                                like = self.generate_engagement_event(watch_start, 'like')
                                self.publish_engagement(like)
                                time.sleep(0.1)
                            
                            if random.random() < 0.1:
                                comment = self.generate_engagement_event(watch_start, 'comment')
                                self.publish_engagement(comment)
                                time.sleep(0.1)
                            
                            if random.random() < 0.05:
                                subscribe = self.generate_engagement_event(watch_start, 'subscribe')
                                self.publish_subscription(subscribe)
                                time.sleep(0.1)
                
                # Log progress
                if (i + 1) % 10 == 0:
                    logger.info(f"Processed {i + 1}/{num_journeys} journeys")
                    
            except Exception as e:
                logger.error(f"Error in journey {i}: {e}")
                continue
        
        # Flush all messages
        self.producer.flush()
        logger.info("Simulation complete!")
    
    def close(self):
        """Close the producer"""
        self.producer.close()


def main():
    """Main entry point"""
    import argparse
    
    parser = argparse.ArgumentParser(description='YouTube Analytics Kafka Producer')
    parser.add_argument('--bootstrap-servers', default='localhost:9092',
                       help='Kafka bootstrap servers')
    parser.add_argument('--num-journeys', type=int, default=1000,
                       help='Number of user journeys to simulate')
    parser.add_argument('--continuous', action='store_true',
                       help='Run continuously (infinite loop)')
    
    args = parser.parse_args()
    
    producer = YouTubeEventProducer(bootstrap_servers=args.bootstrap_servers)
    
    try:
        if args.continuous:
            logger.info("Running in continuous mode...")
            while True:
                producer.simulate_user_journey(num_journeys=100)
                time.sleep(5)  # Wait 5 seconds between batches
        else:
            producer.simulate_user_journey(num_journeys=args.num_journeys)
    except KeyboardInterrupt:
        logger.info("Shutting down...")
    finally:
        producer.close()


if __name__ == '__main__':
    main()

