# AWS S3 Object Cleaner Enhanced

A reliable Python script for deleting all objects from AWS S3 buckets with automatic dependency management, credential monitoring, and Mac compatibility.

## Features

✅ **Automatic Dependency Installation** - Script automatically installs required packages  
✅ **Credential Expiration Detection** - Monitors AWS credentials and alerts on expiration  
✅ **Intelligent Rate Limiting** - Handles AWS throttling with exponential backoff  
✅ **Real-time Progress Monitoring** - Shows deletion progress and performance metrics  
✅ **Graceful Shutdown Handling** - Safe interruption with SIGTERM/SIGINT support  
✅ **Comprehensive Logging** - Detailed logs with timestamps and progress tracking  
✅ **Background Execution Support** - Can run as background process with nohup  
✅ **Mac Compatibility** - Optimized for macOS systems  

## Prerequisites

- **Python 3.7+** (macOS usually comes with Python 3)
- **pip** (Python package installer)
- **AWS credentials** configured (AWS CLI, environment variables, or IAM roles)

## Quick Start (Interactive Installation)

The script will check for dependencies and prompt you to install them if missing:

```bash
# Clone or download the script
git clone <repository-url>
cd <repository-directory>

# Run directly - you'll be prompted to install missing dependencies
python3 S3_Object_Cleaner_Enhanced.py --bucket-arn arn:aws:s3:::your-bucket-name

# If dependencies are missing, you'll see:
# ⚠️  Missing required dependencies: boto3
# 📋 These packages are required for the S3 Object Cleaner to function properly.
#
# 🔧 Installation options:
#    1. Automatic installation (recommended)
#    2. Manual installation
#    3. Exit and install later
#
# ❓ Choose an option (1/2/3):
```

## Manual Installation (Alternative)

If you prefer to install dependencies manually:

### Option 1: Using setup script
```bash
python3 setup.py
```

### Option 2: Using pip directly
```bash
pip3 install -r requirements.txt
```

### Option 3: Install individual packages
```bash
pip3 install boto3>=1.26.0 botocore>=1.29.0
```

## AWS Credentials Setup

Before running the script, ensure AWS credentials are configured:

### Option 1: AWS CLI (Recommended)
```bash
# Install AWS CLI (if not already installed)
brew install awscli

# Configure credentials
aws configure
# OR for SSO
aws sso login
```

### Option 2: Environment Variables
```bash
export AWS_ACCESS_KEY_ID=your-access-key
export AWS_SECRET_ACCESS_KEY=your-secret-key
export AWS_DEFAULT_REGION=us-east-1
```

### Option 3: IAM Roles (for EC2 instances)
No additional setup needed if running on EC2 with proper IAM role.

## Usage

### Basic Usage
```bash
python3 S3_Object_Cleaner_Enhanced.py --bucket-arn arn:aws:s3:::my-bucket-name
```

### Advanced Usage
```bash
# Conservative settings for very large buckets
python3 S3_Object_Cleaner_Enhanced.py \
  --bucket-arn arn:aws:s3:::my-large-bucket \
  --workers 5 \
  --batch-size 500
```

### Background Execution
```bash
# Run in background with nohup
nohup python3 S3_Object_Cleaner_Enhanced.py \
  --bucket-arn arn:aws:s3:::my-bucket > /dev/null 2>&1 &

# Check process status
ps aux | grep S3_Object_Cleaner

# Stop background process
kill $(cat logs/s3_cleaner_enhanced.pid)
```

## Command Line Options

| Option | Description | Default | Example |
|--------|-------------|---------|---------|
| `--bucket-arn` | S3 bucket ARN (required) | - | `arn:aws:s3:::my-bucket` |
| `--workers` | Number of concurrent workers | 10 | `--workers 5` |
| `--batch-size` | Objects per batch | 1000 | `--batch-size 500` |

## Mac-Specific Installation Troubleshooting

### Python Not Found
```bash
# Install Python 3 using Homebrew
brew install python3

# Or use the official installer from python.org
```

### pip Not Available
```bash
# Install pip
curl https://bootstrap.pypa.io/get-pip.py -o get-pip.py
python3 get-pip.py
```

### Permission Issues
```bash
# Use user installation
pip3 install --user boto3 botocore

# Or use virtual environment (recommended)
python3 -m venv venv
source venv/bin/activate
pip install boto3 botocore
```

### SSL Certificate Issues
```bash
# Update certificates
/Applications/Python\ 3.x/Install\ Certificates.command

# Or install certificates via Homebrew
brew install ca-certificates
```

## Monitoring and Logs

The script creates detailed logs in the `logs/` directory:

- **Log file**: `logs/s3_cleanup_enhanced_YYYYMMDD_HHMMSS.log`
- **PID file**: `logs/s3_cleaner_enhanced.pid`

### Real-time Monitoring
```bash
# Watch log file in real-time
tail -f logs/s3_cleanup_enhanced_*.log

# Monitor progress
grep "Progress:" logs/s3_cleanup_enhanced_*.log
```

## Safety Features

### Credential Monitoring
- Automatically detects expired AWS credentials
- Provides clear instructions for credential renewal
- Safely pauses deletion when credentials expire

### Graceful Shutdown
```bash
# Send SIGTERM for graceful shutdown
kill $(cat logs/s3_cleaner_enhanced.pid)

# Force stop (if needed)
kill -9 $(cat logs/s3_cleaner_enhanced.pid)
```

### Rate Limiting
- Intelligent exponential backoff on AWS throttling
- Automatic adjustment of deletion rate
- Prevents overwhelming AWS APIs

## Performance Tuning

### For Large Buckets (>1M objects)
```bash
python3 S3_Object_Cleaner_Enhanced.py \
  --bucket-arn arn:aws:s3:::large-bucket \
  --workers 5 \
  --batch-size 500
```

### For Small Buckets (<100K objects)
```bash
python3 S3_Object_Cleaner_Enhanced.py \
  --bucket-arn arn:aws:s3:::small-bucket \
  --workers 15 \
  --batch-size 1000
```

## Troubleshooting

### Common Issues

1. **"ModuleNotFoundError: No module named 'boto3'"**
   - Solution: The script will auto-install, or run `pip3 install boto3`

2. **"NoCredentialsError: Unable to locate credentials"**
   - Solution: Run `aws configure` or set environment variables

3. **"AccessDenied" errors**
   - Solution: Ensure IAM user/role has `s3:DeleteObject` and `s3:ListBucket` permissions

4. **Script hangs or runs slowly**
   - Solution: Reduce `--workers` and `--batch-size` parameters

### Getting Help

Check the log files for detailed error messages:
```bash
cat logs/s3_cleanup_enhanced_*.log | grep ERROR
```

## Dependencies

- **boto3** (>=1.26.0) - AWS SDK for Python
- **botocore** (>=1.29.0) - Core functionality for boto3

All dependencies are automatically installed when the script runs.

## License

This project is licensed under the MIT License.

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Test on macOS
5. Submit a pull request

## Support

For issues specific to macOS, please include:
- macOS version (`sw_vers`)
- Python version (`python3 --version`)
- Error logs from `logs/` directory
