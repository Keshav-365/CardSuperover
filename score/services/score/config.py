import socketio
from multiprocessing import Process, Queue
from multiprocessing import Manager, Process
from multiprocessing.managers import BaseManager
import multiprocessing

from threading import Thread
from concurrent.futures import ThreadPoolExecutor,ProcessPoolExecutor
import time
import threading 
executor = ProcessPoolExecutor()


manager = Manager()

NOTCREATED=0
OPEN=1
INACTIVE=2
SUSPEND=3
CLOSE=4
SETTLED=5
CANCEL=6
WIN=7
LOSE=8

BALL=1
OVER=2

TEST_VAL=2

PREMATCH=1
INPLAY=2
PREMATCHINPLAY=3

LAYLINE=2
#create Type
AUTO=1
PREDEFINED=2


#Simulations
NUMSIMULATIONS1=4000
NUMSIMULATIONS2=4000
OUTCOMESCORE = {'K':[0,1,1],
                    'J':[1,0,0],
                    'A':[1,0,1], 
                    '2':[2,0,1], 
                    '3':[3,0,1], 
                    '4':[4,0,1], 
                    '6':[6,0,1], 
                    '10':[0,0,1]}


WICKETDEDUCTIONS = {
    0: 2.70,
    1: 1.90,
    2: 1.19,
    3: 0.58,
    4: 0.16,
    5: 0.07
}

LD_DISTINCT_CARDS=['10','A','2','3','4','6','K']

CARD_DISPLAY_MAP = {
    "A": "1",
    "K": "Wicket",
    "10":"0"
}
LD_CARDS_RECEIVED=manager.dict()
LD_CARDS_NOTRECEVIED=manager.dict()


#market type categories
OVERSESSION=10
WICKET=31
ODDEVEN=35

SESSION=23
FANCYLDO=26
LASTDIGITNUMBER=28
#inninings score same as session
INNINGSSCORE=23
WINNERTEAM=8
CARDDELIVERY=41


#Global Variables for local data
LD_OVERSESSION_MARKETS=manager.dict()
LD_SESSIONLDO_MARKETS=manager.dict()
LD_LASTDIGIT_MARKETS=manager.dict()
LD_MARKET_TEMPLATE=manager.dict()

LD_ODDEVEN_MARKETS=manager.dict()
LD_LDO_RUNNERS=manager.dict()

LD_FOW_MARKETS=manager.dict()


LD_DEFAULT_VALUES=manager.dict()
LD_OVER_BALLS=manager.dict()
LD_INNINGSSCORE_MARKETS=manager.dict()
LD_WINNER_MARKETS=manager.dict()
LD_CARDDELIVERY_MARKETS=manager.dict()

LD_DECK=manager.dict()
LD_FULLDECK=manager.dict()


LD_STRIKE_TEAM=manager.dict()

DYNAMICLINE=1
STATICLINE=2


# @sio.on('connect')
# def on_connect():
#     print('Connected to server')
# token = 'c3f93b55-b5b4-4bdc-80fd-a9ef06d436d2'
# sio.connect('https://panelapi.deployed.live/',auth={'token': token} ,transports=['websocket'])

# #sio.connect('http://localhost:3000/',auth={'token': token} ,transports=['websocket'])


# def create_socket_connection(token, url='https://panelapi.deployed.live/'):
#     """
#     Create and return a new Socket.IO client instance.
#     """
#     sio = socketio.Client()

#     @sio.on('connect')
#     def on_connect():
#         print(f"[{id(sio)}] Connected to server")

#     try:
#         sio.connect(url, auth={'token': token}, transports=['websocket'])
#         print(f"[{id(sio)}] Connection established")
#         return sio
#     except Exception as e:
#         print(f"Failed to connect socket: {e}")
#         return None
# token = 'c3f93b55-b5b4-4bdc-80fd-a9ef06d436d2'
# url = 'https://panelapi.deployed.live/'

#sockets = [create_socket_connection(token, url) for _ in range(12)]











# sio = socketio.Client()

# queue = Queue()

# def socket_manager():
#     @sio.event
#     def connect():
#         print('Connected to the server.')
#     token = 'c3f93b55-b5b4-4bdc-80fd-a9ef06d436d2'
#     # Connect to the socket server
#     sio.connect('https://uatpanelapi.deployed.live/',auth={'token': token} ,transports=['websocket'])

#     # Handle outgoing messages
#     while True:
#         data = queue.get()
#         if data is None:  # Shutdown signal
#             break
#         try:
#             sio.emit('updatedEventMarket', data)
#             print("Data sent successfully")
#         except Exception as e:
#             print("Failed to send data:", e)

#     # Disconnect safely
#     sio.disconnect()

# # Start the socket manager process
# socket_process = Process(target=socket_manager)
# socket_process.start()


# def cleanup_socket():
#     """Send a shutdown signal to the socket manager process and join it."""
#     queue.put(None)
#     socket_process.join()






CONNECT_SOCKET=True



ping_event = threading.Event()


sio = socketio.Client()
queue = manager.Queue()

url_socket='https://cardpanelapi.cloudd.in/'
#url_socket='https://cardpanelapi.deployed.live/'


def ping_loop():
    print("✅ Inside ping event  ")
    
    while ping_event.is_set():
        try:
            print("📡 Sending ping...")
            sio.emit("ping")
        except Exception as e:
            print("⚠️ Ping Error:", e)
        time.sleep(10)

def socket_manager():

    @sio.event
    def connect():
        print("✅ Connected to Socket.IO Server")

        # ✅ start ping thread
        ping_event.set()  # ✅ thread-safe
        print("✅ Going to start the ping event")
        Thread(target=ping_loop, daemon=True).start()

    @sio.event
    def disconnect():
        print("❌ Disconnected from Socket.IO Server")

        # ❌ stop ping thread
        ping_event.clear()  # ✅ stop loop safely

    # ✅ optional (debug)
    @sio.on("pong")
    def on_pong(data=None):
        print("🏓 Pong received")

    token = 'c3f93b55-b5b4-4bdc-80fd-a9ef06d436d2'

    try:
        sio.connect(url_socket, auth={'token': token}, transports=['websocket'])
    except Exception as e:
        print("Socket connection failed:", e)
        return

    # 🔁 YOUR EXISTING QUEUE LOOP (UNCHANGED)
    while True:
        try:
            data = queue.get()
            if data is None:
                break

            sio.emit('updatedEventMarket', data)
            print("📤 Sent to socket:", data)

        except Exception as e:
            print("⚠️ Socket Emit Error:", e)

    sio.disconnect()


if CONNECT_SOCKET:
    # ✅ thread start (same as before)
    socket_thread = Thread(target=socket_manager, daemon=True)
    socket_thread.start()
    
else:
    socket_thread=None