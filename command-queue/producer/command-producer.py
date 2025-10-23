import json
import logging
import random
import time

import paho.mqtt.client as mqtt
import paho.mqtt.packettypes as packettypes
import paho.mqtt.properties as properties

logging.basicConfig(
    level=logging.INFO,
    format='[%(asctime)s] %(levelname)s %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)

client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="", protocol=mqtt.MQTTv5)
client.connect("emqx", 1883, 60)
client.loop_start()

colors = ["Green", "Red", "Yellow"]
i = 0

while True:
    color = random.choice(colors)
    i += 1
    payload = json.dumps({"color": color, "n": i})
    props = properties.Properties(packettypes.PacketTypes.PUBLISH)
    props.UserProperty = [("key", "set-color")]
    client.publish("commands/device1", payload=payload, qos=1, properties=props)
    logger.info(f"Sent command: {payload}")
    time.sleep(0.5)
