"""aws-sns-simulator: Amazon SNS in memory for boto3: topics, subscriptions, filter policies and delivery to SQS,
Lambda and HTTP, on a clock you can move.

    import boto3
    from sns_simulator import Simulator

    with Simulator() as sim:
        sns = boto3.client("sns", region_name="us-east-1")
        arn = sns.create_topic(Name="orders")["TopicArn"]
        sns.publish(TopicArn=arn, Message="hello")
        sim.inspect("orders").messages        # ["hello"]
"""
from .delivery import Delivery
from .engine import Clock, Engine, NotSimulated, Published, SnsError
from .filters import FilterPolicyError
from .filters import matches as filter_matches
from .hook import Simulator, SubscriptionView, TopicView

__version__ = "0.1.0"
__all__ = ["Simulator", "Clock", "Engine", "Delivery", "Published", "TopicView", "SubscriptionView", "SnsError",
           "NotSimulated", "FilterPolicyError", "filter_matches"]
