# This is the content for your new file: test_client.py
import socket, time, random

PORT = 12346 # Make sure this matches the port your server is using

print(f"Connecting to server on port {PORT}...")
s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
s.connect(('127.0.0.1', PORT))

print("Sending 10,000 PUT commands...")
for i in range(10000):
    # Using a smaller key range to ensure some keys are overwritten
    key = f"stress_key_{random.randint(0, 500)}"
    val = f"value_{i}"
    cmd = f"PUT {key} {val}\n"

    s.sendall(cmd.encode())
    s.recv(1024) # Wait for the "OK" response from your server

print("Test finished!")
s.close()