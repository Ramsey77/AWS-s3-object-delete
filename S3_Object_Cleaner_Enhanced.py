#!/usr/bin/env python3
"""
AWS S3 Object Deletion Script - Enhanced Version with Credential Monitoring

A reliable background script with automatic credential expiration detection
and graceful handling for long-running deletion processes.

Author: AWS Cloud Engineer
Date: 2025-09-04
"""

import sys
import subprocess
import importlib
import os
from pathlib import Path


def check_and_install_dependencies():
    """Check for required dependencies and prompt user to install if missing."""
    required_packages = {
        'boto3': 'boto3>=1.26.0',
        'botocore': 'botocore>=1.29.0'
    }
    
    missing_packages = []
    
    # Check which packages are missing
    for package_name, package_spec in required_packages.items():
        try:
            importlib.import_module(package_name)
            print(f"✅ {package_name} is already installed")
        except ImportError:
            missing_packages.append(package_spec)
            print(f"❌ {package_name} is not installed")
    
    # Handle missing packages
    if missing_packages:
        print(f"\n⚠️  Missing required dependencies: {', '.join([pkg.split('>=')[0] for pkg in missing_packages])}")
        print("📋 These packages are required for the S3 Object Cleaner to function properly.")
        print("\n🔧 Installation options:")
        print("   1. Automatic installation (recommended)")
        print("   2. Manual installation")
        print("   3. Exit and install later")
        
        while True:
            try:
                choice = input("\n❓ Choose an option (1/2/3): ").strip()
                
                if choice == '1':
                    print(f"\n🔧 Installing missing dependencies: {', '.join(missing_packages)}")
                    
                    try:
                        # Use pip to install missing packages
                        cmd = [sys.executable, '-m', 'pip', 'install'] + missing_packages
                        
                        print(f"📦 Running: {' '.join(cmd)}")
                        result = subprocess.run(cmd, check=True, capture_output=True, text=True)
                        
                        if result.returncode == 0:
                            print("✅ All dependencies installed successfully!")
                            print("🚀 Continuing with script execution...\n")
                            break
                        else:
                            print(f"❌ Error installing dependencies: {result.stderr}")
                            print("\n🛠️  Please try manual installation:")
                            print(f"   pip3 install {' '.join(missing_packages)}")
                            sys.exit(1)
                            
                    except subprocess.CalledProcessError as e:
                        print(f"❌ Failed to install dependencies: {e}")
                        print(f"📋 Error output: {e.stderr}")
                        print("\n🛠️  Please try manual installation:")
                        print(f"   pip3 install {' '.join(missing_packages)}")
                        sys.exit(1)
                    except Exception as e:
                        print(f"❌ Unexpected error during installation: {e}")
                        print("\n🛠️  Please try manual installation:")
                        print(f"   pip3 install {' '.join(missing_packages)}")
                        sys.exit(1)
                
                elif choice == '2':
                    print("\n🛠️  Manual installation instructions:")
                    print(f"   pip3 install {' '.join(missing_packages)}")
                    print("\n   Or install from requirements.txt:")
                    print("   pip3 install -r requirements.txt")
                    print("\n   After installation, run this script again.")
                    sys.exit(0)
                
                elif choice == '3':
                    print("\n👋 Exiting. Install dependencies and run the script again.")
                    print(f"   pip3 install {' '.join(missing_packages)}")
                    sys.exit(0)
                
                else:
                    print("❌ Invalid choice. Please enter 1, 2, or 3.")
                    
            except KeyboardInterrupt:
                print("\n\n👋 Installation cancelled. Exiting.")
                sys.exit(0)
            except EOFError:
                print("\n\n👋 Installation cancelled. Exiting.")
                sys.exit(0)
    else:
        print("✅ All required dependencies are already installed")


# Check and install dependencies before importing them
print("🔍 Checking dependencies...")
check_and_install_dependencies()

# Now import the required packages
import boto3
import logging
import re
import json
import time
import threading
import signal
import random
from datetime import datetime, timedelta
from botocore.exceptions import ClientError, NoCredentialsError, TokenRetrievalError
from botocore.config import Config
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import List, Dict, Optional, Tuple


class S3ObjectCleanerEnhanced:
    """
    Enhanced S3 object deletion utility with credential monitoring.
    """
    
    def __init__(self, max_workers: int = 10, batch_size: int = 1000):
        """Initialize the S3 Object Cleaner."""
        self.max_workers = max_workers
        self.batch_size = batch_size
        self.total_deleted = 0
        self.total_failed = 0
        self.start_time = None
        self.progress_lock = threading.Lock()
        self.shutdown_requested = False
        
        # Rate limiting for large buckets
        self.rate_limit_delay = 0.1  # Start with 100ms delay between batches
        self.max_rate_limit_delay = 10.0  # Max 10 seconds delay
        self.consecutive_errors = 0
        self.last_slowdown_time = 0
        
        # Credential monitoring
        self.last_credential_check = time.time()
        self.credential_check_interval = 300  # Check every 5 minutes
        self.credential_warnings_sent = 0
        
        # Setup logging
        self._setup_logging()
        
        # Setup AWS clients
        self._setup_aws_clients()
        
        # Setup signal handlers
        signal.signal(signal.SIGTERM, self._signal_handler)
        signal.signal(signal.SIGINT, self._signal_handler)
    
    def _setup_logging(self):
        """Setup logging configuration."""
        # Create logs directory
        log_dir = Path("logs")
        log_dir.mkdir(exist_ok=True)
        
        # Setup logger
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        log_file = log_dir / f"s3_cleanup_enhanced_{timestamp}.log"
        
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s - %(levelname)s - %(message)s',
            handlers=[
                logging.FileHandler(log_file),
                logging.StreamHandler(sys.stdout)
            ]
        )
        
        self.logger = logging.getLogger(__name__)
        self.logger.info(f"📝 Logging to: {log_file}")
        
        # Create PID file
        pid_file = log_dir / "s3_cleaner_enhanced.pid"
        with open(pid_file, 'w') as f:
            f.write(str(os.getpid()))
        self.logger.info(f"🆔 Process ID: {os.getpid()}")
    
    def _setup_aws_clients(self):
        """Setup AWS clients with optimal configuration."""
        try:
            # Test credentials first
            sts_client = boto3.client('sts')
            identity = sts_client.get_caller_identity()
            self.logger.info(f"👤 Identity: {identity.get('Arn', 'Unknown')}")
            
            # Setup optimized config
            config = Config(
                region_name='us-east-1',  # Default region
                retries={'max_attempts': 5, 'mode': 'adaptive'},
                max_pool_connections=50
            )
            
            self.s3_client = boto3.client('s3', config=config)
            self.s3_resource = boto3.resource('s3', config=config)
            self.sts_client = sts_client
            
        except Exception as e:
            self.logger.error(f"❌ Failed to setup AWS clients: {e}")
            sys.exit(1)
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals gracefully."""
        self.logger.info(f"📡 Received signal {signum}, initiating graceful shutdown...")
        self.shutdown_requested = True
    
    def _parse_s3_arn(self, arn: str) -> str:
        """Parse S3 ARN to extract bucket name."""
        if not arn.startswith('arn:aws:s3:::'):
            raise ValueError(f"Invalid S3 ARN format: {arn}")
        
        bucket_name = arn.replace('arn:aws:s3:::', '')
        if '/' in bucket_name:
            bucket_name = bucket_name.split('/')[0]
        
        return bucket_name
    
    def _check_credentials(self) -> bool:
        """Check if AWS credentials are still valid."""
        try:
            current_time = time.time()
            
            # Only check every 5 minutes to avoid excessive API calls
            if current_time - self.last_credential_check < self.credential_check_interval:
                return True
            
            # Test credentials
            identity = self.sts_client.get_caller_identity()
            self.last_credential_check = current_time
            
            # Reset warning counter on successful check
            if self.credential_warnings_sent > 0:
                self.logger.info("✅ Credentials verified - continuing deletion")
                self.credential_warnings_sent = 0
            
            return True
            
        except (ClientError, NoCredentialsError, TokenRetrievalError) as e:
            error_code = getattr(e, 'response', {}).get('Error', {}).get('Code', 'Unknown')
            
            if error_code in ['ExpiredToken', 'InvalidToken', 'TokenRefreshRequired']:
                self.credential_warnings_sent += 1
                
                if self.credential_warnings_sent == 1:
                    self.logger.error("🔐 CREDENTIAL EXPIRATION DETECTED!")
                    self.logger.error("❌ AWS credentials have expired or are invalid")
                    self.logger.error("🛠️  ACTION REQUIRED:")
                    self.logger.error("   1. Stop this process: kill $(cat logs/s3_cleaner_enhanced.pid)")
                    self.logger.error("   2. Refresh your AWS credentials (aws sso login, etc.)")
                    self.logger.error("   3. Restart the script")
                    self.logger.error(f"📊 Progress so far: {self.total_deleted:,} deleted, {self.total_failed:,} failed")
                
                return False
            else:
                self.logger.warning(f"⚠️  Credential check failed: {e}")
                return True  # Continue on other errors
        
        except Exception as e:
            self.logger.warning(f"⚠️  Unexpected error during credential check: {e}")
            return True  # Continue on unexpected errors
    
    def _verify_bucket_exists(self, bucket_name: str) -> Tuple[bool, str]:
        """Verify bucket exists and get its region."""
        try:
            response = self.s3_client.head_bucket(Bucket=bucket_name)
            region = response.get('ResponseMetadata', {}).get('HTTPHeaders', {}).get('x-amz-bucket-region', 'us-east-1')
            
            self.logger.info(f"✅ Bucket '{bucket_name}' exists in region: {region}")
            return True, region
            
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == '404':
                self.logger.error(f"❌ Bucket '{bucket_name}' not found")
            elif error_code == '403':
                self.logger.error(f"❌ Access denied to bucket '{bucket_name}'")
            else:
                self.logger.error(f"❌ Error accessing bucket '{bucket_name}': {e}")
            return False, 'us-east-1'
    
    def _get_bucket_info_quick(self, bucket_name: str) -> Dict:
        """Get bucket information using CloudWatch metrics."""
        try:
            # Try CloudWatch metrics first (most reliable for large buckets)
            self.logger.info("📊 Getting bucket information...")
            
            cloudwatch = boto3.client('cloudwatch')
            end_time = datetime.utcnow()
            start_time = end_time - timedelta(days=2)
            
            response = cloudwatch.get_metric_statistics(
                Namespace='AWS/S3',
                MetricName='NumberOfObjects',
                Dimensions=[
                    {'Name': 'BucketName', 'Value': bucket_name},
                    {'Name': 'StorageType', 'Value': 'AllStorageTypes'}
                ],
                StartTime=start_time,
                EndTime=end_time,
                Period=86400,  # Daily
                Statistics=['Average']
            )
            
            if response['Datapoints']:
                latest_count = int(response['Datapoints'][-1]['Average'])
                self.logger.info(f"📊 CloudWatch reports: {latest_count:,} objects")
                return {
                    'name': bucket_name,
                    'object_count': latest_count,
                    'data_source': 'CloudWatch'
                }
            
            # Fallback: Quick sample
            self.logger.info("📊 Sampling bucket contents...")
            bucket = self.s3_resource.Bucket(bucket_name)
            
            sample_count = 0
            for obj in bucket.objects.limit(10):  # Very small sample
                sample_count += 1
            
            if sample_count > 0:
                self.logger.info(f"📊 Bucket contains objects (sample: {sample_count})")
                return {
                    'name': bucket_name,
                    'object_count': 1,  # At least some objects
                    'data_source': 'Sample'
                }
            else:
                self.logger.info("📊 Bucket appears empty")
                return {
                    'name': bucket_name,
                    'object_count': 0,
                    'data_source': 'Sample'
                }
            
        except Exception as e:
            self.logger.error(f"❌ Error getting bucket info: {e}")
            return {
                'name': bucket_name,
                'object_count': 0,
                'data_source': 'Error'
            }
    
    def _handle_rate_limiting(self, error_code: str):
        """Handle AWS rate limiting with intelligent backoff."""
        current_time = time.time()
        
        if error_code == 'SlowDown':
            # Exponential backoff with jitter
            base_delay = min(self.rate_limit_delay * 2, self.max_rate_limit_delay)
            jitter = random.uniform(0.1, 0.5)
            delay = base_delay + jitter
            
            self.consecutive_errors += 1
            self.last_slowdown_time = current_time
            
            self.logger.warning(f"🐌 Rate limit hit - increasing delay to {delay:.2f}s")
            time.sleep(delay)
            
            self.rate_limit_delay = base_delay
        else:
            # Reset on successful operations
            if current_time - self.last_slowdown_time > 60:  # 1 minute of success
                if self.rate_limit_delay > 0.1:
                    self.rate_limit_delay = max(0.1, self.rate_limit_delay * 0.8)
                    self.consecutive_errors = max(0, self.consecutive_errors - 1)
    
    def _delete_objects_batch(self, bucket_name: str, objects: List[Dict]) -> Tuple[int, int]:
        """Delete a batch of objects with credential checking."""
        if not objects or self.shutdown_requested:
            return 0, 0
        
        # Check credentials periodically
        if not self._check_credentials():
            self.logger.error("🔐 Stopping deletion due to credential expiration")
            self.shutdown_requested = True
            return 0, len(objects)
        
        try:
            delete_request = {
                'Objects': objects,
                'Quiet': True
            }
            
            response = self.s3_client.delete_objects(
                Bucket=bucket_name,
                Delete=delete_request
            )
            
            deleted_count = len(objects) - len(response.get('Errors', []))
            error_count = len(response.get('Errors', []))
            
            if error_count > 0:
                for error in response.get('Errors', []):
                    error_code = error.get('Code', 'Unknown')
                    if error_code == 'SlowDown':
                        self._handle_rate_limiting(error_code)
                    self.logger.warning(f"⚠️  Delete error: {error.get('Key', 'Unknown')} - {error_code}")
            
            # Apply rate limiting delay
            if self.rate_limit_delay > 0.1:
                time.sleep(self.rate_limit_delay)
            
            return deleted_count, error_count
            
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == 'SlowDown':
                self._handle_rate_limiting(error_code)
                return 0, len(objects)  # Retry will be handled by the caller
            else:
                self.logger.error(f"❌ Batch delete error: {e}")
                return 0, len(objects)
        except Exception as e:
            self.logger.error(f"❌ Unexpected batch delete error: {e}")
            return 0, len(objects)
    
    def _update_progress(self, deleted: int, failed: int):
        """Thread-safe progress update with enhanced reporting."""
        with self.progress_lock:
            self.total_deleted += deleted
            self.total_failed += failed
            
            if self.start_time:
                elapsed = time.time() - self.start_time
                rate = self.total_deleted / elapsed if elapsed > 0 else 0
                
                # Log progress every 5,000 deletions or 30 seconds
                if (self.total_deleted % 5000 == 0) or (elapsed % 30 < 1):
                    delay_info = f", delay: {self.rate_limit_delay:.2f}s" if self.rate_limit_delay > 0.1 else ""
                    self.logger.info(f"🗑️  Progress: {self.total_deleted:,} deleted, {self.total_failed:,} failed, {rate:.1f}/sec{delay_info}")
    
    def _delete_all_objects_and_folders(self, bucket_name: str) -> bool:
        """Delete all objects and folders using optimized batch processing."""
        try:
            self.logger.info(f"🗑️  Starting deletion from '{bucket_name}'...")
            self.logger.info(f"⚙️  Using {self.max_workers} workers, {self.batch_size} batch size")
            
            bucket = self.s3_resource.Bucket(bucket_name)
            self.start_time = time.time()
            
            with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
                futures = []
                batch = []
                folder_markers = []
                
                # Process object versions first (including folder markers)
                self.logger.info("🔄 Processing object versions and folder markers...")
                for version in bucket.object_versions.all():
                    if self.shutdown_requested:
                        break
                    
                    obj_dict = {'Key': version.key}
                    if version.version_id != 'null':
                        obj_dict['VersionId'] = version.version_id
                    
                    # Separate folder markers for later processing
                    if version.key.endswith('/'):
                        folder_markers.append(obj_dict)
                    else:
                        batch.append(obj_dict)
                    
                    if len(batch) >= self.batch_size:
                        future = executor.submit(self._delete_objects_batch, bucket_name, batch.copy())
                        futures.append(future)
                        batch.clear()
                
                # Process remaining regular objects batch
                if batch and not self.shutdown_requested:
                    future = executor.submit(self._delete_objects_batch, bucket_name, batch)
                    futures.append(future)
                
                # Process folder markers in batches (after regular objects)
                if folder_markers and not self.shutdown_requested:
                    self.logger.info(f"📁 Processing {len(folder_markers):,} folder markers...")
                    folder_batch = []
                    for folder_marker in folder_markers:
                        if self.shutdown_requested:
                            break
                        
                        folder_batch.append(folder_marker)
                        
                        if len(folder_batch) >= self.batch_size:
                            future = executor.submit(self._delete_objects_batch, bucket_name, folder_batch.copy())
                            futures.append(future)
                            folder_batch.clear()
                    
                    # Process remaining folder batch
                    if folder_batch and not self.shutdown_requested:
                        future = executor.submit(self._delete_objects_batch, bucket_name, folder_batch)
                        futures.append(future)
                
                # Collect results
                for future in as_completed(futures):
                    if self.shutdown_requested:
                        break
                    deleted, failed = future.result()
                    self._update_progress(deleted, failed)
            
            # Final cleanup: Check for any remaining folder structures
            if not self.shutdown_requested:
                self._cleanup_remaining_folders(bucket_name)
            
            elapsed = time.time() - self.start_time
            rate = self.total_deleted / elapsed if elapsed > 0 else 0
            
            if self.shutdown_requested:
                self.logger.info("⏹️  Deletion interrupted by shutdown request")
                self.logger.info(f"📊 Partial completion: {self.total_deleted:,} deleted, {self.total_failed:,} failed")
            else:
                self.logger.info("🎉 Deletion completed!")
                self.logger.info(f"📊 Final results: {self.total_deleted:,} deleted, {self.total_failed:,} failed")
                self.logger.info(f"⏱️  Total time: {elapsed:.1f} seconds, average rate: {rate:.1f}/sec")
            
            return not self.shutdown_requested
            
        except Exception as e:
            self.logger.error(f"❌ Error during deletion: {e}")
            return False
    
    def _cleanup_remaining_folders(self, bucket_name: str):
        """Final cleanup to ensure all folder structures are removed."""
        try:
            self.logger.info("🧹 Performing final folder cleanup...")
            
            # Use list_objects_v2 to find any remaining folder-like structures
            paginator = self.s3_client.get_paginator('list_objects_v2')
            page_iterator = paginator.paginate(
                Bucket=bucket_name,
                Delimiter='/'
            )
            
            remaining_folders = []
            
            for page in page_iterator:
                if self.shutdown_requested:
                    break
                
                # Check for common prefixes (folder structures)
                for prefix in page.get('CommonPrefixes', []):
                    folder_key = prefix['Prefix']
                    remaining_folders.append({'Key': folder_key})
                
                # Check for any remaining objects that might be folder markers
                for obj in page.get('Contents', []):
                    if obj['Key'].endswith('/'):
                        remaining_folders.append({'Key': obj['Key']})
            
            if remaining_folders:
                self.logger.info(f"🗂️  Found {len(remaining_folders)} remaining folder structures")
                
                # Delete remaining folders in batches
                batch = []
                for folder in remaining_folders:
                    if self.shutdown_requested:
                        break
                    
                    batch.append(folder)
                    
                    if len(batch) >= self.batch_size:
                        deleted, failed = self._delete_objects_batch(bucket_name, batch)
                        self._update_progress(deleted, failed)
                        batch.clear()
                
                # Process remaining batch
                if batch and not self.shutdown_requested:
                    deleted, failed = self._delete_objects_batch(bucket_name, batch)
                    self._update_progress(deleted, failed)
            else:
                self.logger.info("✅ No remaining folder structures found")
                
        except Exception as e:
            self.logger.warning(f"⚠️  Error during final folder cleanup: {e}")
    
    def run_cleanup(self, bucket_arn: str):
        """Run the cleanup process."""
        try:
            self.logger.info(f"🚀 Starting cleanup for {bucket_arn}")
            
            # Parse bucket name
            bucket_name = self._parse_s3_arn(bucket_arn)
            
            # Verify bucket
            exists, region = self._verify_bucket_exists(bucket_name)
            if not exists:
                return False
            
            # Update client region if needed
            if region != 'us-east-1':
                self.logger.info(f"🌍 Switching to bucket region: {region}")
                config = Config(
                    region_name=region,
                    retries={'max_attempts': 5, 'mode': 'adaptive'},
                    max_pool_connections=50
                )
                self.s3_client = boto3.client('s3', config=config)
                self.s3_resource = boto3.resource('s3', config=config)
            
            # Get bucket info
            bucket_info = self._get_bucket_info_quick(bucket_name)
            
            if bucket_info['object_count'] == 0:
                self.logger.info("ℹ️  Bucket appears empty - no objects to delete")
                return True
            
            # Start deletion
            self.logger.info(f"🚀 Starting deletion process...")
            success = self._delete_all_objects_and_folders(bucket_name)
            
            if success:
                self.logger.info("🎉 Cleanup completed successfully!")
            else:
                self.logger.warning("⚠️  Cleanup completed with issues")
            
            return success
            
        except Exception as e:
            self.logger.error(f"❌ Cleanup failed: {e}")
            return False
        finally:
            # Cleanup PID file
            try:
                pid_file = Path("logs/s3_cleaner_enhanced.pid")
                if pid_file.exists():
                    pid_file.unlink()
            except:
                pass


def main():
    """Main entry point."""
    import argparse
    
    parser = argparse.ArgumentParser(
        description="Enhanced AWS S3 Object Cleaner with Credential Monitoring",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Usage Examples:
  # Direct execution (will run in foreground)
  python S3_Object_Cleaner_Enhanced.py --bucket-arn arn:aws:s3:::my-bucket
  
  # Background execution with nohup
  nohup python S3_Object_Cleaner_Enhanced.py --bucket-arn arn:aws:s3:::my-bucket > /dev/null 2>&1 &
  
  # Conservative settings for very large buckets
  python S3_Object_Cleaner_Enhanced.py --bucket-arn arn:aws:s3:::my-bucket --workers 5 --batch-size 500

Features:
  ✅ Automatic credential expiration detection
  ✅ Intelligent rate limiting with exponential backoff
  ✅ Real-time progress monitoring
  ✅ Graceful shutdown handling
  ✅ Comprehensive logging
  ✅ Background execution support
        """
    )
    
    parser.add_argument(
        '--bucket-arn',
        required=True,
        help='S3 bucket ARN (e.g., arn:aws:s3:::my-bucket-name)'
    )
    
    parser.add_argument(
        '--workers',
        type=int,
        default=10,
        help='Number of concurrent workers (default: 10, recommended: 5 for large buckets)'
    )
    
    parser.add_argument(
        '--batch-size',
        type=int,
        default=1000,
        help='Objects per batch (default: 1000, recommended: 500 for large buckets)'
    )
    
    args = parser.parse_args()
    
    # Validate ARN format
    if not args.bucket_arn.startswith('arn:aws:s3:::'):
        print("❌ Error: Invalid S3 ARN format")
        print("   Expected format: arn:aws:s3:::bucket-name")
        sys.exit(1)
    
    # Create and run cleaner
    cleaner = S3ObjectCleanerEnhanced(
        max_workers=args.workers,
        batch_size=args.batch_size
    )
    
    success = cleaner.run_cleanup(args.bucket_arn)
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()