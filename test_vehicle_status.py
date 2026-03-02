import urllib.request
import ssl
import sys

def main():
    if len(sys.argv) < 3:
        print("Usage: python3 test_vehicle_status.py <email> <password>")
        sys.exit(1)

    # Disable SSL verification and allow TLSv1
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    
    # Try to set minimum TLS version to TLSv1.0 if supported by OpenSSL
    try:
        ctx.minimum_version = ssl.TLSVersion.TLSv1
    except Exception as e:
        print(f"Warning: Could not set minimum TLS version: {e}")
        ctx.options |= ssl.OP_NO_SSLv2 | ssl.OP_NO_SSLv3

    url = "https://tap.saicmotor.com/api.app/v1/app/login"
    
    try:
        print(f"Testing connection to {url}...")
        req = urllib.request.Request(url, method='POST')
        req.add_header('Content-Type', 'text/html')
        with urllib.request.urlopen(req, context=ctx, data=b"", timeout=10) as response:
            print(f"Response Status: {response.getcode()}")
    except urllib.error.URLError as e:
        print(f"URLError: {e}")
    except Exception as e:
        print(f"Unexpected error: {e}")

if __name__ == "__main__":
    main()
