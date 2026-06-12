#!/usr/bin/env python3
import os
import uuid
import sys
import argparse
import time
from email.utils import formatdate

class Colors:
    HEADER = '\033[95m'
    BLUE = '\033[94m'
    CYAN = '\033[96m'
    GREEN = '\033[92m'
    WARNING = '\033[93m'
    FAIL = '\033[91m'
    ENDC = '\033[0m'
    BOLD = '\033[1m'

def print_banner():
    os.system('cls' if os.name == 'nt' else 'clear')
    banner = f"""{Colors.CYAN}
    ____  _________ ___________      __         
   / __ \/  _/ ___// ____/ __ \__  __/ /_  ___  
  / /_/ // / \__ \/ __/ / /_/ / / / / / / ___/  
 / _, _// / ___/ / /___/ ____/ /_/ / / (__  )   
/_/ |_/___//____/_____/_/    \__,_/_/_/____/    
{Colors.ENDC}
{Colors.BOLD}🛠️  RISEPULSE CRYPTOGRAPHIC PAYLOAD GENERATOR{Colors.ENDC}
{Colors.BLUE}======================================================{Colors.ENDC}"""
    print(banner)

def check_dependencies():
    try:
        import pgpy
        return pgpy
    except ImportError:
        print(f"\n{Colors.FAIL}❌ CRITICAL FAULT: Missing 'pgpy' library.{Colors.ENDC}")
        print(f"{Colors.WARNING}💡 Action Required:{Colors.ENDC} Please install the cryptographic library by running:")
        print(f"   {Colors.BOLD}pip install pgpy{Colors.ENDC}\n")
        sys.exit(1)

def prompt_user(prompt_text, default_value):
    user_input = input(f"{Colors.GREEN}[?]{Colors.ENDC} {prompt_text} {Colors.WARNING}[{default_value}]{Colors.ENDC}: ").strip()
    return user_input if user_input else default_value

def draw_progress_bar(iteration, total, prefix='', length=40, fill='█'):
    percent = ("{0:.1f}").format(100 * (iteration / float(total)))
    filled_length = int(length * iteration // total)
    bar = fill * filled_length + '-' * (length - filled_length)
    sys.stdout.write(f'\r{Colors.CYAN}{prefix} |{bar}| {percent}% Complete{Colors.ENDC}')
    sys.stdout.flush()
    if iteration == total: 
        print()

def generate_encrypted_email(index, pub_key, sender_email, pgpy):
    plaintext = f"This is REAL Delta Chat Benchmark Message #{index}\nSecret Code: {uuid.uuid4()}"
    
    msg = pgpy.PGPMessage.new(plaintext)
    encrypted_msg = pub_key.encrypt(msg)
    
    raw_pgp = str(encrypted_msg)
    clean_lines = [line for line in raw_pgp.splitlines() if not (line.startswith("Version:") or line.startswith("Comment:"))]
    pgp_block = "\n".join(clean_lines).strip()
    
    boundary = f"18b5f1641cf9738a_a17a5646e17dd4ca_{uuid.uuid4().hex[:16]}"
    msg_id = f"<{uuid.uuid4()}@localhost>"
    current_date = formatdate(localtime=False)
    rand_id = uuid.uuid4().hex[:8]
    
    eml = f"""Return-Path: <{sender_email}>
Received: by riselabs.local (envelope-sender <{sender_email}>)
 with UTF8ESMTPS id {rand_id}; {current_date}
Content-Type: multipart/encrypted; protocol="application/pgp-encrypted"; 
    boundary="{boundary}"
MIME-Version: 1.0
From: <{sender_email}>
To: "hidden-recipients": ;
Subject: [...]
Date: {current_date}
Message-ID: {msg_id}
Chat-Version: 1.0


--{boundary}
Content-Type: application/pgp-encrypted; charset="utf-8"
Content-Description: PGP/MIME version identification
Content-Transfer-Encoding: 7bit

Version: 1

--{boundary}
Content-Type: application/octet-stream; name="encrypted.asc"; 
    charset="utf-8"
Content-Description: OpenPGP encrypted message
Content-Disposition: inline; filename="encrypted.asc";
Content-Transfer-Encoding: 7bit

{pgp_block}


--{boundary}--
"""
    return eml.replace('\r\n', '\n').replace('\n', '\r\n')

def main():
    pgpy = check_dependencies()
    
    default_count = "1000"
    default_sender = "base@riselabs.local"
    default_outdir = "payloads"
    default_pubkey = "pubkey.asc"

    if len(sys.argv) == 1:
        print_banner()
        print(f"{Colors.BOLD}Welcome to the RISEPulse Payload Generator.{Colors.ENDC}")
        print("Press [ENTER] to accept the default values in brackets.\n")
        
        args = argparse.Namespace()
        
        count_input = prompt_user("How many unique payloads to generate?", default_count)
        args.count = int(count_input) if count_input.isdigit() else int(default_count)
        
        args.sender = prompt_user("Base Sender Template (Must match config.toml)", default_sender)
        args.outdir = prompt_user("Output Directory", default_outdir)
        args.pubkey = prompt_user("Public Key File (.asc)", default_pubkey)
        
        print(f"\n{Colors.BLUE}======================================================{Colors.ENDC}\n")
    else:
        parser = argparse.ArgumentParser(description="Generate PGP Encrypted Payloads for RISEPulse")
        parser.add_argument("--count", type=int, default=int(default_count), help="Number of payloads to generate")
        parser.add_argument("--sender", type=str, default=default_sender, help="Base sender email template")
        parser.add_argument("--outdir", type=str, default=default_outdir, help="Output directory path")
        parser.add_argument("--pubkey", type=str, default=default_pubkey, help="Public PGP key file path")
        args = parser.parse_args()

    os.makedirs(args.outdir, exist_ok=True)

    if not os.path.exists(args.pubkey):
        print(f"{Colors.FAIL}❌ FATAL ERROR: Cryptographic Public Key '{args.pubkey}' not found.{Colors.ENDC}")
        print(f"{Colors.WARNING}💡 Action Required:{Colors.ENDC} You must provide a valid PGP key to encrypt the benchmark payloads.\n")
        print(f"{Colors.BOLD}👉 Just copy and paste this command to generate and export the key instantly:{Colors.ENDC}")
        
        quick_cmd = f"printf \"Key-Type: RSA\\nKey-Length: 4096\\nSubkey-Type: RSA\\nSubkey-Length: 4096\\nName-Real: RISEPulse\\nName-Email: {args.sender}\\nExpire-Date: 0\\n%%no-protection\\n%%commit\\n\" | gpg --batch --generate-key && gpg --armor --export \"{args.sender}\" > {args.pubkey}"
             
        print(f"   {Colors.CYAN}{quick_cmd}{Colors.ENDC}\n")
        sys.exit(1)

    try:
        pub_key, _ = pgpy.PGPKey.from_file(args.pubkey)
    except Exception as e:
        print(f"{Colors.FAIL}❌ CRYPTO ERROR: Failed to parse the public key: {e}{Colors.ENDC}")
        sys.exit(1)

    print(f"⏳ {Colors.BOLD}Initializing RISEPulse Encryption Engine...{Colors.ENDC}")
    print(f"🎯 Target Volume: {args.count} payloads | 📧 Sender: {args.sender}\n")

    draw_progress_bar(0, args.count, prefix='⚙️  Encrypting:')
    start_time = time.time()

    for i in range(args.count):
        payload_content = generate_encrypted_email(i + 1, pub_key, args.sender, pgpy)
        file_path = os.path.join(args.outdir, f"payload_{i+1}.eml")
        
        with open(file_path, "w", newline='') as f:
            f.write(payload_content)
            
        draw_progress_bar(i + 1, args.count, prefix='⚙️  Encrypting:')

    elapsed_time = time.time() - start_time
    
    print(f"\n{Colors.GREEN}✅ SUCCESS: Mission accomplished in {elapsed_time:.2f} seconds.{Colors.ENDC}")
    print(f"📂 {args.count} Payloads stored in '{Colors.BOLD}./{args.outdir}{Colors.ENDC}'.")
    print(f"🚀 You are now ready to launch {Colors.BOLD}RISEPulse{Colors.ENDC}!\n")

if __name__ == "__main__":
    main()