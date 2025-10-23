import argparse
import logging
import time

import paho.mqtt.client as mqtt

logging.basicConfig(
    level=logging.INFO,
    format='[%(asctime)s] %(levelname)s %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)

parser = argparse.ArgumentParser()
parser.add_argument('--interval', type=float, default=0.1)
parser.add_argument('--count', type=int, default=500)
parser.add_argument('--topic', default='jobs')
args = parser.parse_args()

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
client.connect("emqx", 1883, 60)
client.loop_start()

for i in range(args.count):
    client.publish(args.topic, payload=f"job {i}", qos=1)
    logger.info(f"Sent job {i} to {args.topic}")
    time.sleep(args.interval)

client.loop_stop()
client.disconnect()
logger.info("Producer finished.")
