from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.staticfiles import StaticFiles # 받은 경로를 합쳐서, 디스크에서 파일을 읽은 후 HTTP 응답으로 보내주는 클래스
import asyncio, random, json # asyncio : 비동기 함수를 실행시키는 실행 엔진(모듈)
from datetime import datetime, timezone

app = FastAPI()

# ====================== 다중 클라이언트 =====================
class ConnectionManager:
    def __init__(self):
        self.active_connections: list[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)
        print(f"[연결] 현재 접속자 수: {len(self.active_connections)}")

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections: # 웹소켓 disconenct 부분과 broadcast 두 곳에서 비동기로 소환하고 있기 때문에, 동시에 둘 다 지우려고 하면 에러 -> 있는 경우에만 삭제
            self.active_connections.remove(websocket)
            print(f"[해제] 현재 접속자 수: {len(self.active_connections)}")

    async def broadcast(self, message: str):
        dead_connections = []
        for connection in self.active_connections: # 연결되어 있는 모든 클라이언트에
            try: 
                await connection.send_text(message)
            except Exception: # 도중에 어떤 클라이언트가 끊기면, 에러가 타고 올라가서 data_generator()까지 멈춰버림
                dead_connections.append(connection) # 연결 끊긴 클라이언트들 따로 모아서 

        for connection in dead_connections:
            self.disconnect(connection) # 한번에 연결 목록에서 제거, 재연결하려면 클라이언트쪽에서 새로 connect 해야함

manager = ConnectionManager()

# ===================== 가상 데이터 생성 =======================
battery = 100.0
status = "idle"
pos_x, pos_y = 0.0, 0.0

async def data_generator():
    global battery, status, pos_x, pos_y
    while True:
        # 상태 전환 (8% 확률)
        if random.random() < 0.08:
            status = random.choice(["idle", "moving", "charging"])

        # 배터리 갱신
        if status == "charging":
            battery = min(100, battery + random.uniform(0.5, 2)) # uniform(0.5, 2) : 0.5부터 2 사이의 실수를 무작위 추첨
        elif status == "moving":
            battery = max(4, battery - random.uniform(0.5, 1.5))
        else:  # idle : 대기 중
            battery = max(4, battery - random.uniform(0.05, 0.2))

        # 위치 랜덤워크
        pos_x = max(-18, min(18, pos_x + random.uniform(-1.6, 1.6)))
        pos_y = max(-18, min(18, pos_y + random.uniform(-1.6, 1.6)))

        payload = { # payload : 서버가 클라이언트에게 전달할 실제 데이터 뭉치
            "battery": round(battery, 1), # 소수점 1번째 자리까지 반올림
            "status": status,
            "position": {"x": round(pos_x, 2), "y": round(pos_y, 2)},
            "timestamp": datetime.now(timezone.utc).isoformat(), # UTC 기준 시각
        }

        await manager.broadcast(json.dumps(payload)) # dumps : 딕셔너리를 JSON 문자열로 변환
        await asyncio.sleep(1) # 1초 간격으로 데이터 생성


# ======================== 엔드포인트 ==========================
@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            data = await websocket.receive_text() # 연결 유지/종료 감지용 (echo 없음)
    except WebSocketDisconnect: # 클라이언트 쪽에서 websocket 연결이 끊겼을 때 서버 쪽 코드에서 발생하는 예외
        manager.disconnect(websocket)
    except Exception as e:
        print(f"예상치 못한 에러: {e}")
        manager.disconnect(websocket)

app.mount("/", StaticFiles(directory="static", html=True), name="static") # '/'로 시작하는 모든 경로는 StaticFiles앱한테 넘겨라


@app.on_event("startup") # 서버가 켜져서 완전히 준비 완료되는 시점에 딱 한 번 실행
async def startup_event():
    asyncio.create_task(data_generator()) # 백그라운드에서 새로운 상태 데이터 계속 생성