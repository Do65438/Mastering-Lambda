import boto3
import os
from datetime import datetime

ec2 = boto3.client('ec2')
ddb = boto3.resource('dynamodb')
sns = boto3.client('sns')

TABLE = os.environ.get("TABLE_NAME", "ZombieResourceTracker")
TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN")

def lambda_handler(event, context):
    table = ddb.Table(TABLE)
    zombie_count = 0
    timestamp = datetime.utcnow().isoformat()

    # -------- EBS: Unattached Volumes --------
    volumes = ec2.describe_volumes(
        Filters=[{"Name": "status", "Values": ["available"]}]
    )["Volumes"]

    for v in volumes:
        volume_id = v["VolumeId"]

        table.put_item(
            Item={
                "ResourceId": volume_id,
                "ResourceType": "EBS",
                "State": "UNATTACHED",
                "DetectedAt": timestamp
            }
        )

        sns.publish(
            TopicArn=TOPIC_ARN,
            Subject="Zombie EBS Volume Detected",
            Message=f"Unattached EBS volume found: {volume_id}"
        )

        zombie_count += 1

    # -------- EC2: Stopped Instances --------
    instances = ec2.describe_instances(
        Filters=[{"Name": "instance-state-name", "Values": ["stopped"]}]
    )

    for reservation in instances["Reservations"]:
        for instance in reservation["Instances"]:
            instance_id = instance["InstanceId"]

            table.put_item(
                Item={
                    "ResourceId": instance_id,
                    "ResourceType": "EC2",
                    "State": "STOPPED",
                    "DetectedAt": timestamp
                }
            )

            sns.publish(
                TopicArn=TOPIC_ARN,
                Subject="Zombie EC2 Instance Detected",
                Message=f"Stopped EC2 instance found: {instance_id}"
            )

            zombie_count += 1

    return {
        "TotalZombieResourcesDetected": zombie_count,
        "EBS_Zombies": len(volumes)
    }
