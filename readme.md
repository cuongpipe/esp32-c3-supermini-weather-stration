# Chỉ biên dịch (không nạp):
pio run

# biên dịch và nạp
pio run -t upload

# Mở Serial Monitor để xem log:
pio device monitor

# Vừa nạp xong là tự mở Serial Monitor luôn (rất tiện):
pio run -t upload -t monitor


# 1. Nạp Firmware (Code)
pio run -t upload --upload-port COM3

# 2. Nạp File System (Lưu file blocklist.bin vào Flash)
pio run -t uploadfs --upload-port COM3

pio run -t upload -t monitor --upload-port COM3

pio run -t monitor --upload-port COM3
