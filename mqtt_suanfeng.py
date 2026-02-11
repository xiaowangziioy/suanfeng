import uuid

import paho.mqtt.client as mqtt
import time
import json
from sqlmodel import SQLModel
from loguru import logger
from fastapi import FastAPI
from fastapi.responses import ORJSONResponse


app = FastAPI(
    title="mqtt_suanfeng",
    version="1.0",
    openapi_url=f"/api/v1.0/openapi.json",
    default_response_class=ORJSONResponse,
)


global_data = {}


def run() -> None:
    from asynctor.contrib.fastapi import runserver
    runserver(app, port=8081, reload=False)


class MQTTSubscriber:
    def __init__(self, broker, port=1883, client_id="soc001"):
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id)
        self.client.username_pw_set("xxx", "xxxx")
        self.client.on_connect = self.on_connect
        self.client.on_message = self.on_message
        self.client.on_disconnect = self.on_disconnect

        # 连接配置
        self.client.connect(broker, port, keepalive=5) # keepalive 心跳间隔
        logger.info(f"✅ 订阅端启动 | ID: {client_id} | 连接中...")

    def on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            logger.info(f"❌ 订阅端连接失败: {reason_code}")
        else:
            logger.info(f"订阅端 已连接到MQTT代理")
            client.subscribe("", qos=0)
            client.subscribe("", qos=2)

    def on_message(self, client, userdata, message):
        try:
            payload = json.loads(message.payload.decode())
            if "taskReturn" in message.topic:
                logger.info(f"收到消息任务接收结果============= [QoS:{message.qos} {payload=}")
                task_id = payload["taskId"]
                if task_id not in global_data:
                    global_data[task_id] = {
                        "task_result": payload
                    }
                else:
                    global_data[task_id]["task_result"] = payload
            else:
                task_id = payload['taskData']['taskId']
                task_status = payload['taskData']['taskStatus']
                door_status = payload['doorStatus']
                data = {
                    "doorStatus": door_status,
                    "taskStatus": task_status,
                }
                if task_id not in global_data:
                    global_data[task_id] = {
                        "task_status": data
                    }
                else:
                    global_data[task_id]["task_status"] = data
                logger.info(f"收到消息 舱门{payload['doorStatus']} 状态{payload['taskData']['taskStatus']} id {payload['taskData']['taskId']} [QoS:{message.qos} {payload=}")
           
        except Exception as e:
            logger.info(f"❗ 订阅者消息解析失败: {str(e)}")

    def publish_task(self, payload: dict):
        """发布任务"""
        topic = f""
        result = self.client.publish(
            topic,
            payload=json.dumps(payload),
            qos=2,
            retain=False  # 保留最后一条消息
        )
        if result.rc == mqtt.MQTT_ERR_SUCCESS:
            logger.info(f"任务已发送: {topic} |  {payload=}")
        else:
            logger.info(f"任务发送失败: {mqtt.error_string(result.rc)}")

    def publish_open_door(self, payload: dict):
        """开舱门"""
        topic = f""
        result = self.client.publish(
            topic,
            payload=json.dumps(payload),
            qos=2,
            retain=False  # 保留最后一条消息
        )
        if result.rc == mqtt.MQTT_ERR_SUCCESS:
            logger.info(f"开舱门已发送: {topic} |  {payload=}")
        else:
            logger.info(f"开舱门发送失败: {mqtt.error_string(result.rc)}")

    def on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties):
        logger.info(f"⚠️ 订阅者连接断开: {reason_code}")

    def start(self):
        self.client.loop_start()
        #self.client.loop_forever()

    def stop(self):
        self.client.loop_stop()
        self.client.disconnect()


subscriber = MQTTSubscriber("")
subscriber.start()


class AddTask(SQLModel):
    timestamp: int | None = int(time.time()*1000)
    taskId: str | None = str(uuid.uuid4()).split("-")[0]
    stopPointList: list | None = []


class GetTaskStatus(SQLModel):
    taskId: str


class OpenDoor(SQLModel):
    timestamp: int | None = int(time.time()*1000)
    taskId: str | None = str(uuid.uuid4()).split("-")[0]
    doorControl: int | None = 0 


@app.post("/api/v1.0/addTask")
async def addTask(body: AddTask):
    logger.info(f"received add task {body=}")
    subscriber.publish_task(body.model_dump())
    for i in range(10):
        result = global_data.get(body.taskId,{}).get("task_result")
        if result:
            return result
        time.sleep(1)
    return {"returnCode": -1}


@app.post("/api/v1.0/getTaskStatus")
async def getTaskStatus(body: GetTaskStatus):
    logger.info(f"received get task status {body=}")
    result = global_data.get(body.taskId,{}).get("task_status", {})
    return result


@app.post("/api/v1.0/openDoor")
async def open_door(body: OpenDoor):
    logger.info(f"received open door {body=}")
    subscriber.publish_open_door(body.model_dump())
    for i in range(10):
        result = global_data.get(body.taskId,{}).get("task_status",{}).get("doorStatus")
        if result == 0:
            return {"doorStatus": result}
        time.sleep(1)
    return {"doorStatus": None}

if __name__ == "__main__":
    run()
   
