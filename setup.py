#!/usr/bin/env python3
"""
Setup script for AWS S3 Object Cleaner Enhanced
Ensures all dependencies are installed on Mac systems
"""

import sys
import subprocess
import platform
import os
from pathlib import Path


def check_python_version():
    """Check if Python version is compatible."""
    if sys.version_info < (3, 7):
        print("❌ Python 3.7 or higher is required")
        print(f"   Current version: {sys.version}")
        return False
    print(f"✅ Python version: {sys.version.split()[0]}")
    return True


def check_pip():
    """Check if pip is available."""
    try:
        subprocess.run([sys.executable, '-m', 'pip', '--version'], 
                      check=True, capture_output=True)
        print("✅ pip is available")
        return True
    except subprocess.CalledProcessError:
        print("❌ pip is not available")
        return False


def install_dependencies():
    """Install required dependencies."""
    requirements_file = Path(__file__).parent / "requirements.txt"
    
    if not requirements_file.exists():
        print("❌ requirements.txt not found")
        return False
    
    try:
        print("📦 Installing dependencies from requirements.txt...")
        cmd = [sys.executable, '-m', 'pip', 'install', '-r', str(requirements_file)]
        
        result = subprocess.run(cmd, check=True, capture_output=True, text=True)
        
        if result.returncode == 0:
            print("✅ Dependencies installed successfully!")
            return True
        else:
            print(f"❌ Error installing dependencies: {result.stderr}")
            return False
            
    except subprocess.CalledProcessError as e:
        print(f"❌ Failed to install dependencies: {e}")
        print(f"📋 Error output: {e.stderr}")
        return False


def check_aws_cli():
    """Check if AWS CLI is available (optional but recommended)."""
    try:
        result = subprocess.run(['aws', '--version'], 
                              check=True, capture_output=True, text=True)
        print(f"✅ AWS CLI available: {result.stdout.strip()}")
        return True
    except (subprocess.CalledProcessError, FileNotFoundError):
        print("⚠️  AWS CLI not found (optional but recommended)")
        print("   Install with: brew install awscli")
        return False


def main():
    """Main setup function."""
    print("🚀 AWS S3 Object Cleaner Enhanced - Setup")
    print("=" * 50)
    
    # Check system
    print(f"🖥️  System: {platform.system()} {platform.release()}")
    
    # Check Python version
    if not check_python_version():
        sys.exit(1)
    
    # Check pip
    if not check_pip():
        print("\n🛠️  Please install pip:")
        if platform.system() == "Darwin":  # macOS
            print("   curl https://bootstrap.pypa.io/get-pip.py -o get-pip.py")
            print("   python3 get-pip.py")
        sys.exit(1)
    
    # Install dependencies
    if not install_dependencies():
        sys.exit(1)
    
    # Check AWS CLI (optional)
    check_aws_cli()
    
    print("\n🎉 Setup completed successfully!")
    print("\n📋 Next steps:")
    print("   1. Configure AWS credentials (aws configure or aws sso login)")
    print("   2. Run the script: python3 S3_Object_Cleaner_Enhanced.py --bucket-arn arn:aws:s3:::your-bucket")
    print("\n📖 For more information, see README.md")


if __name__ == "__main__":
    main()