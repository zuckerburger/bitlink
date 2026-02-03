"""
    Python 3
    Usage: python3 TCPClient3.py localhost 12000
    coding: utf-8
    
    Author: Samuel Bryett
"""
from socket import *
import sys
import json
import threading
import time 

BUFFER = 1024
HBT_PERIOD = 2
CMD_STRING = 'Available commands are: get, lap, lpf, pub, sch, unp, xit'
# Function definitions

# Authenticates user in order to join BitTrickle and further communicate with server
def login(clientSocket, serverAddress):
    while True:
        username = input("Enter username: ")
        password = input("Enter password: ")

        # send login details as a JSON object for server to parse
        message = json.dumps({"request": "AUTH", "username": username, "password": password})
        clientSocket.sendto(message.encode(), serverAddress)

        data, recieverAddress = clientSocket.recvfrom(BUFFER)
        receivedMessage = json.loads(data.decode())

        if receivedMessage.get("response") == "ERR":
            print("Authentication failed. Please try again.")
        elif receivedMessage.get("response") == "OK":
            print("Welcome to BitTrickle!")

            run(clientSocket, serverAddress, receivedMessage.get("port"))
            break

        else:
            print(f"Unexpected server response: {data}\n Terminating connection.")
            break

# Runs while logged in user is active with heartbeat mechanism and run commands
def run(clientSocket, serverAddress, port):
    # Keep heartbeats in a separate thread so user can still send commands
    heartbeat_thread = Heartbeat(clientSocket, serverAddress)
    heartbeat_thread.start()

    # Start TCP socket thread
    upload_thread = UploadThread(port)
    upload_thread.start()

    cmds = ["get", "lap", "lpf", "pub", "sch", "unp", "xit"]
    print(CMD_STRING)
    while True:
        userInput = input('> ')
        cmd_args = userInput.split(" ", 1)
        cmd = cmd_args[0]
        if cmd in cmds:
            # Exit program and close all threads, no server interaction required
            if cmd == "xit":
                heartbeat_thread.stop()
                clientSocket.close()
                print("Goodbye!")
                upload_thread.stop()
                break

            # No second argument, give an empty string
            if (len(cmd_args) < 2):
                cmd_args.append("")

            # Send request with command in request field and secondary input in input field
            message = json.dumps({"request": cmd, "input": cmd_args[1]})
            clientSocket.sendto(message.encode(), serverAddress)
            
            # Recieve response
            data, _ = clientSocket.recvfrom(BUFFER)
            try:
                response = json.loads(data.decode())
            except json.JSONDecodeError:
                print(f"Received a non-JSON message from server: {data}")     

            # List all active peers
            if cmd == "lap":
                clients = response.get("clients")
                numClients = len(clients)
                if numClients == 0:
                    print("No active peers")
                else:
                    if (numClients == 1):
                        print("1 active peer:")
                    else:
                        print(numClients, "active peers:")
                    for client in clients:
                        print(client)

            #List all published files
            elif cmd == "pub":
                if response.get("response") == "OK":
                    print("File published successfully")
                else:
                    print("File published unsuccessfully")
            
            #Unpublish a file
            elif cmd == "unp":
                if response.get("response") == "OK":
                    print("File unpublished successfully")
                else: 
                    print("File unpublication failed")

            #List files published by user
            elif cmd == "lpf":
                files = response.get("files")
                numFiles = len(files)
                if numFiles == 0:
                    print("No files published")
                else:
                    if (numFiles == 1):
                        print("1 file published:")
                    else:
                        print(numFiles, "files published:")
                    for file in files:
                        print(file)
            
            # Search for files
            elif cmd == "sch":
                files = response.get("files")
                numFiles = len(files)

                if numFiles == 0:
                    print("No files found")
                else:
                    if (numFiles == 1):
                        print("1 file found:")
                    else:
                        print(numFiles, "files found:")
                    for file in files:
                        print(file)

            # Download a file 
            elif cmd == "get":
                if response.get("response") == "OK":
                    port = response.get("port")
                    filename = cmd_args[1]
                    download_thread = DownloadThread(port, filename)
                    download_thread.start()

                else:
                    print("File not found")

            else:
                print("Invalid command. Please try again")
                print(CMD_STRING)

# Class that periodically sends a heartbeat to the server to indicate its still active on a thread
class Heartbeat:
    def __init__(self, clientSocket, serverAddress):
        self.clientSocket = clientSocket
        self.serverAddress = serverAddress
        self.thread = threading.Thread(target=self.run)
        self.thread_flag = False

    def start(self):
        self.thread_flag = True
        self.thread.start()

    def stop(self):
        self.thread_flag = False
        self.thread.join()

    def run(self):
        while self.thread_flag:
            heartbeat_message = json.dumps({"request": "HBT"})
            self.clientSocket.sendto(heartbeat_message.encode(), self.serverAddress)
            time.sleep(HBT_PERIOD)

# Thread for listening on a socket and uploading files to peers through TCP connection
class UploadThread:
    def __init__(self, port):
        self.port = port
        self.thread = threading.Thread(target=self.listen)
        self.listen_thread_flag = False
    def start(self):
        self.listen_thread_flag = True
        self.thread.start()

    def stop(self):
        self.listen_thread_flag = False
        self.thread.join()

    # Thread for listening for download requests
    def listen(self):
        MAX_QUEUE = 5
        TIMEOUT_SEC = 1

        # Bind a TCP socket to the given port and listen for peers trying to connect
        with socket(AF_INET, SOCK_STREAM) as serverPeerSocket:
            serverPeerSocket.bind(('localhost', self.port))
            serverPeerSocket.listen(MAX_QUEUE)
            # Timeout to check flag while socket is running accept
            serverPeerSocket.settimeout(TIMEOUT_SEC)

            while self.listen_thread_flag:
                # Try block catches error if peer server socket times out 
                try:
                    # Accept incoming connection and upload to peer's socket
                    newSocket, clientAddress = serverPeerSocket.accept()
                    filename = newSocket.recv(BUFFER)
                    with open(filename, "rb") as file:

                        # Send chunks of size BUFFER until end of file 
                        while chunk := file.read(BUFFER):
                            newSocket.sendall(chunk)
                        # Send an extra empty chunk to indicate end of file to client peer
                        newSocket.sendall(("").encode())
                    newSocket.close()
                
                # If error was due to timeout, continue and check flag before starting accept again
                except timeout:
                    continue
# Thread for downloading files from a server socket to recieve a file
class DownloadThread:          
    def __init__(self, port, filename):
        self.port = port
        self.filename = filename
        self.thread = threading.Thread(target=self.download)
        self.download_thread_flag = False

    def start(self):
        self.download_thread_flag = True
        self.thread.start()

    def stop(self):
        self.download_thread_flag = False
        self.thread.join()

    # Thread for downloading files
    def download(self):
        with socket(AF_INET, SOCK_STREAM) as peerSocket:
            peerSocket.connect(('localhost', self.port))
            peerSocket.sendall(self.filename.encode())

            with open(self.filename, 'wb') as file:
                # Write data chunk to file until end of file (empty string) recieved
                while self.download_thread_flag:
                    chunk = peerSocket.recv(BUFFER)
                    if chunk == b"":
                        break
                    file.write(chunk)
                print(f"{self.filename} downloaded successfully\n> ", end='')



#Checking correct number of arguments given
if len(sys.argv) != 3:
    print("\n===== Error usage, python3 TCPClient3.py SERVER_IP SERVER_PORT ======\n")
    exit(0)
serverHost = sys.argv[1]
serverPort = int(sys.argv[2])
serverAddress = (serverHost, serverPort)

# define a UDP socket for the client side, it would be used to communicate with the server
clientSocket = socket(AF_INET, SOCK_DGRAM)

login(clientSocket, serverAddress)
clientSocket.close()

