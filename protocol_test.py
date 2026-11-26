from protocol import encode_message, decode_message

encoded = encode_message("JOIN", {
    "name": "Alice"
})

print("Encoded message:")
print(encoded)

decoded = decode_message(encoded[:-1])

print("Decoded message:")
print(decoded)

print("Message type:", decoded["type"])
print("Username:", decoded["data"]["name"])
