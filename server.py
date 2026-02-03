"""
    Python 3
    Usage: python3 TCPserver3.py 12000
    coding: utf-8
    
    Author: Samuel Bryett z5588327
"""
from socket import *
from threading import Thread, Lock
import sys
import json
from datetime import datetime, timedelta
import time
import random

# Acquire server port from command line argument
if len(sys.argv) != 2:
    print("\n===== Error usage, python3 TCPserver3.py SERVER_PORT ======\n")
    exit(0)
serverHost = "127.0.0.1"
serverPort = int(sys.argv[1])
serverAddress = (serverHost, serverPort)

# Define socket for the server side and bind address for UDP
serverSocket = socket(AF_INET, SOCK_DGRAM)
serverSocket.bind(serverAddress)

# Read user credentials from current working directory and return set of usernames and passwords
def get_user_credentials():
    credentials_set = {}
    
    with open("credentials.txt", "r") as file:
        for line in file:
            # Strip removes trailing newline character, and split separates string by whitespace
            user = line.strip().split(' ')

            # If a username and password wasn't found or format was incorrect skip to next line
            if len(user) != 2:
                continue
            credentials_set[user[0]] = user[1]
    return credentials_set

# Printing timestamped messages to server terminal

class ClientThread(Thread):
    def __init__(self, clientAddress, message):
        Thread.__init__(self)
        self.clientAddress = clientAddress
        self.message = message
        self.username = "UNKNOWN_USER"
        self.running = True

    # Printing timestamped messages to server terminal   
    def print_msg(self, message):
        time = datetime.now()
        message = message.upper()
        timestamp = time.strftime(f"%H:%M:%S.%f")
        print(f"{timestamp}: {str(self.clientAddress[1])}: ", end='')
        if message == "OK" or message == "ERR":
            print(f"Sent {message} to {self.username}")
        else:
            print(f"Recieved {message} from {self.username}")

    def run(self):
        try:
            # Parse the JSON message
            request = json.loads(self.message)
            
            # Handle authentication
            if request.get("request") == "AUTH":
                self.process_login(request)
            
            # Handle commands only if authenticated
            elif self.clientAddress in authenticated_clients:
                self.username = authenticated_clients[self.clientAddress]
                command = request.get("request")
                
                # Heartbeat mechanism
                if command == "HBT":
                    self.heartbeat()

                # List all active peers
                elif command == "lap":
                    users = list(authenticated_clients.values())
                    users.remove(self.username)
                    self.send_message(json.dumps({"clients": users}))
                    self.print_msg("OK")
                
                # Publish a file to the server
                elif command == "pub":
                    filename = request.get("input")
                    msg = {"response": "ERR"}

                    if filename: 
                        msg = {"response": "OK"}
                        # If file hasn't been published by any users
                        if (filename not in published_files):
                            published_files[filename] = []

                        # Publish file if user hasn't published same file already
                        if (self.username not in published_files[filename]):
                            published_files[filename].append(self.username)

                            # If user hasn't published a file before
                            if self.username not in user_files:
                                user_files[self.username] = []
                            user_files[self.username].append(filename)
                    
                    self.send_message(json.dumps(msg))
                    self.print_msg(msg.get("response"))

                # List all files published by current user
                elif command == "lpf":
                    if self.username not in user_files:
                        user_files[self.username] = []
                    self.send_message(json.dumps({"files": user_files[self.username]}))
                    self.print_msg("OK")

                elif command == "unp":
                    filename = request.get("input")
                    msg = {"response": "ERR"}

                    if filename: 
                        # If file hasn't been published by any users
                        if (filename in published_files and self.username in published_files[filename]):
                            msg = {"response": "OK"}
                            published_files[filename].remove(self.username)
                            user_files[self.username].remove(filename)

                    
                    self.send_message(json.dumps(msg))
                    self.print_msg(msg.get("response"))
                
                elif command == "sch":
                    substring = request.get("input")
                    files = []
                    
                    # Initialise user files
                    if self.username not in user_files:
                        user_files[self.username] = [] 

                    # Check the list of active peers excluding the client and their files published
                    for user in authenticated_clients.values():
                        if user in user_files and user != self.username:
                            for file in user_files[user]:

                                # Only add file if not already added, contains substring, and not published by current user
                                if (
                                    file not in files 
                                    and substring in file 
                                    and file not in user_files[self.username]
                                    ):

                                    files.append(file)

                    self.send_message(json.dumps({"files": files}))
                    self.print_msg("OK")
                
                # Download a file from a user
                elif command == "get":
                    file = request.get("input")
                    msg = "OK"
                    portNum = -1

                    if not file or file not in published_files:
                        msg = "ERR"

                     # Get port number of peer with file and send to client
                    else:
                        # Find first user that has file that is online
                        users = published_files[file]
                        onlineUser = None
                        for user in users:
                            if user in list(authenticated_clients.values()):
                                onlineUser = user
                                break
                        if onlineUser == None:
                            msg = "ERR"
                        else: 
                            portNum = peer_sockets[user]

                    self.send_message(json.dumps({"response": msg, "port": portNum}))
                    self.print_msg(msg)

                else:
                    self.print_msg("ERR")
                    self.send_message("Unknown command. Please try again.")
            else:
                self.send_message("ERR")

        except:
            self.print_msg("Invalid request")
            self.print_msg("ERR")
            self.send_message("ERR")

        # Return statement closes thread
        return
    def process_login(self, request):
        self.username = request.get("username")
        password = request.get("password")
        self.print_msg("auth")

        message = "ERR"
        portNum = 49152
        # Check user details are valid, in credentials files, and user is not in use already
        if (
            self.username in USER_CREDENTIALS 
            and USER_CREDENTIALS[self.username] == password 
            and self.username not in authenticated_clients.values() 
            and self.clientAddress not in authenticated_clients):
            
            authenticated_clients[self.clientAddress] = self.username
            message = "OK"

            #Create a unique port number for client
            while portNum in list(peer_sockets.values()):
                portNum = random.randint(49152, 65535)
            peer_sockets[self.username] = portNum

            # Since user was just authenticated initialise heartbeat time
            heartbeat_times[self.clientAddress] = datetime.now()

        self.print_msg(message)
        self.send_message(json.dumps({"response": message, "port": portNum}))

    # Function for updating heartbeat times
    def heartbeat(self):
        heartbeat_times[self.clientAddress] = datetime.now()
        self.print_msg("HBT")
    
    def send_message(self, message):
        serverSocket.sendto(message.encode(), self.clientAddress)
       
# User credentials (for authentication)
USER_CREDENTIALS = get_user_credentials()

# Tracks active users, mapping client addresses to usernames
authenticated_clients = {}

# Tracks hearbeat times, mapping client addresses to heartbeat times
heartbeat_times = {}

# Tracks published files, mapping file names to array of users that have published the file 
published_files = {}

# Dictionary of usernames mapped to array of files that the user owns
user_files = {}

# Dictionary that maps usernames to TCP socket port numbers
peer_sockets = {}

# Lock for thread to avoid a race scenario
heartbeat_lock = Lock()

HBT_WAIT_TIME = 3
BUFFER = 1024

# Separate thread for constantly monitoring heartbeats of users periodically
def check_heartbeats():
    while True:
        now = datetime.now() 
        with heartbeat_lock:
            # Convert to a list so that elements can be removed as you iterate  without errors
            for address, last_hbt in list(heartbeat_times.items()):
                if datetime.now() - last_hbt > timedelta(seconds=3):
                    # Remove client data from all relevant dictionaries
                    peer_sockets.pop(authenticated_clients[address])
                    authenticated_clients.pop(address, None)
                    heartbeat_times.pop(address, None)

        time.sleep(HBT_WAIT_TIME)  
print("\n===== UDP Server is running =====")

# Start the heartbeat checking thread
heartbeat_checker_thread = Thread(target=check_heartbeats)
heartbeat_checker_thread.start()

print("===== Waiting for connection requests from clients... =====")

# Main server loop to accept incoming client connections
while True:
    data, clientAddress = serverSocket.recvfrom(BUFFER)
    message = data.decode()
    
    # Start a new thread to handle the client's request
    clientThread = ClientThread(clientAddress, message)
    clientThread.start()