import json
import logging

import paho.mqtt.client as mqtt

logging.basicConfig(
    level=logging.INFO,
    format='[%(asctime)s] %(levelname)s %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)

def on_connect(client, userdata, flags, reason_code, properties):
    logger.info(f"Device connected with result code {reason_code}")
    client.subscribe("$q/commands/device1")

def on_message(client, userdata, msg):
    command = json.loads(msg.payload.decode())
    logger.info(f"I am {command['color']} now")

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
client.on_connect = on_connect
client.on_message = on_message

client.connect("emqx", 1883, 60)

client.loop_forever()
