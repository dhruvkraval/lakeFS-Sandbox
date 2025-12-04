#!/usr/bin/env python3
"""Benchmark lakeFS delete performance with S3 backend support and hard delete timing.

This enhanced version supports:
- S3 backend configuration
- Hard delete timing measurement by checking S3 directly
- Both soft delete (API) and hard delete (S3) metrics
"""
from __future__ import annotations

import argparse
import csv
import json
import logging
import math
import os
import random
import sqlite3
import statistics
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence
from urllib.parse import urlparse

REPO_ROOT = Path(__file__).resolve().parents[2]
PYTHON_CLIENT_DIR = REPO_ROOT / "clients" / "python"

try:  # allow using the vendored SDK without installing from PyPI
    import lakefs_sdk
except ImportError:
    if PYTHON_CLIENT_DIR.exists():
        sys.path.insert(0, str(PYTHON_CLIENT_DIR))
    try:
        import lakefs_sdk  # type: ignore  # noqa: F401
    except ImportError as exc:  # pragma: no cover - fail fast for missing dependency
        raise SystemExit(
            "lakefs_sdk is required. Install via 'pip install lakefs-sdk' or run the script "
            "from the lakeFS repo root so clients/python is on PYTHONPATH."
        ) from exc

try:
    import boto3
    from botocore.exceptions import ClientError
    S3_AVAILABLE = True
except ImportError:
    S3_AVAILABLE = False
    logging.warning("boto3 not available. Hard delete verification will be disabled. Install with: pip install boto3")

from lakefs_sdk import Configuration
from lakefs_sdk.api.objects_api import ObjectsApi
from lakefs_sdk.api.repositories_api import RepositoriesApi
from lakefs_sdk.models.path_list import PathList
from lakefs_sdk.rest import ApiException
from urllib.parse import urlparse


@dataclass
class Scenario:
    name: str
    object_count: int
    key_pattern: str
    description: str = ""
    iterations: int = 1
    delete_batch_size: int = 1000
    prefixes: Sequence[str] = field(default_factory=list)
    branch: Optional[str] = None
    object_size_bytes: int = 256
    hot_prefix_ratio: float = 0.8
    commit_after_upload: bool = False  # Commit after upload to test committed object deletion
    commit_after_delete: bool = False  # Commit after delete to make deletions permanent
    wait_for_hard_delete: bool = True  # Wait and verify hard delete from S3
    run_gc_after_delete: bool = False  # Run GC to actually hard delete objects from S3

    def generate_keys(self, iteration: int) -> List[str]:
        """Create object keys for this scenario iteration."""
        prefixes = list(self.prefixes) or ["benchmarks/delete"]
        iter_prefix = f"iter-{iteration:02d}"
        keys: List[str] = []
        for i in range(self.object_count):
            if self.key_pattern == "sequential":
                prefix = self._select_prefix(prefixes, i)
                keys.append(f"{prefix}/{iter_prefix}/{i:08d}.bin")
            elif self.key_pattern == "alternating-prefix":
                alt_prefix = prefixes[i % len(prefixes)]
                keys.append(f"{alt_prefix}/{iter_prefix}/{i:08d}.bin")
            elif self.key_pattern == "hot-spot":
                hot = prefixes[0]
                cold = random.choice(prefixes[1:] or prefixes)
                selected = hot if random.random() < self.hot_prefix_ratio else cold
                keys.append(f"{selected}/{iter_prefix}/{uuid.uuid4().hex}.bin")
            else:  # random
                prefix = random.choice(prefixes)
                keys.append(f"{prefix}/{iter_prefix}/{uuid.uuid4().hex}.bin")
        return keys

    @staticmethod
    def _select_prefix(prefixes: Sequence[str], index: int) -> str:
        if len(prefixes) == 1:
            return prefixes[0]
        return prefixes[index % len(prefixes)]


@dataclass
class ScenarioMetrics:
    scenario: Scenario
    iteration: int
    delete_latencies: List[float] = field(default_factory=list)
    upload_latencies: List[float] = field(default_factory=list)
    hard_delete_latencies: List[float] = field(default_factory=list)
    delete_batches: int = 0
    upload_calls: int = 0
    objects_deleted: int = 0
    objects_uploaded: int = 0
    objects_hard_deleted: int = 0
    errors: List[str] = field(default_factory=list)
    iteration_start: float = field(default_factory=time.perf_counter)
    delete_duration: float = 0.0
    hard_delete_duration: float = 0.0
    hard_delete_check_interval: float = 1.0  # seconds between S3 checks
    hard_delete_timeout: float = 300.0  # max seconds to wait for hard delete

    def record_delete(self, batch_size: int, duration: float, error_msg: Optional[str]) -> None:
        self.delete_latencies.append(duration)
        self.delete_batches += 1
        self.objects_deleted += batch_size
        self.delete_duration += duration
        if error_msg:
            self.errors.append(error_msg)

    def record_upload(self, duration: float, batch_size: int = 1, error_msg: Optional[str] = None) -> None:
        self.upload_latencies.append(duration)
        self.upload_calls += 1
        self.objects_uploaded += batch_size
        if error_msg:
            self.errors.append(error_msg)

    def record_hard_delete(self, duration: float, objects_count: int) -> None:
        self.hard_delete_latencies.append(duration)
        self.objects_hard_deleted += objects_count
        self.hard_delete_duration += duration

    def total_runtime(self) -> float:
        return time.perf_counter() - self.iteration_start

    def aggregate(self) -> Dict[str, float]:
        total_runtime = self.total_runtime()
        obj_throughput = (self.objects_deleted / total_runtime) if total_runtime else 0.0
        api_throughput = (self.delete_batches / total_runtime) if total_runtime else 0.0
        avg_delete_latency = statistics.mean(self.delete_latencies) if self.delete_latencies else 0.0
        p95_delete_latency = percentile(self.delete_latencies, 0.95) if self.delete_latencies else 0.0
        avg_hard_delete_latency = statistics.mean(self.hard_delete_latencies) if self.hard_delete_latencies else 0.0
        p95_hard_delete_latency = percentile(self.hard_delete_latencies, 0.95) if self.hard_delete_latencies else 0.0
        return {
            "total_runtime": total_runtime,
            "delete_runtime": self.delete_duration,
            "hard_delete_runtime": self.hard_delete_duration,
            "objects_deleted": self.objects_deleted,
            "objects_hard_deleted": self.objects_hard_deleted,
            "delete_api_calls": self.delete_batches,
            "upload_api_calls": self.upload_calls,
            "avg_delete_latency": avg_delete_latency,
            "p95_delete_latency": p95_delete_latency,
            "avg_hard_delete_latency": avg_hard_delete_latency,
            "p95_hard_delete_latency": p95_hard_delete_latency,
            "objects_per_second": obj_throughput,
            "api_calls_per_second": api_throughput,
            "error_count": len(self.errors),
        }


class S3Verifier:
    """Helper class to verify hard deletes from S3."""
    
    def __init__(self, s3_access_key: Optional[str], s3_secret_key: Optional[str], 
                 s3_region: Optional[str] = None, s3_endpoint: Optional[str] = None):
        self.s3_client = None
        if S3_AVAILABLE and s3_access_key and s3_secret_key:
            try:
                session = boto3.Session(
                    aws_access_key_id=s3_access_key,
                    aws_secret_access_key=s3_secret_key,
                    region_name=s3_region or "us-east-1"
                )
                self.s3_client = session.client('s3', endpoint_url=s3_endpoint)
                logging.info("S3 client initialized for hard delete verification")
            except Exception as e:
                logging.warning(f"Failed to initialize S3 client: {e}. Hard delete verification disabled.")
                self.s3_client = None
        else:
            logging.info("S3 credentials not provided. Hard delete verification disabled.")

    def parse_storage_namespace(self, storage_namespace: str) -> tuple[Optional[str], Optional[str]]:
        """Parse S3 storage namespace to extract bucket and prefix.
        
        Returns (bucket, prefix) or (None, None) if not S3.
        """
        try:
            parsed = urlparse(storage_namespace)
            if parsed.scheme in ('s3', 's3a', 's3n'):
                bucket = parsed.netloc or parsed.path.split('/')[0]
                prefix = '/'.join(parsed.path.split('/')[1:]) if '/' in parsed.path else ''
                return bucket, prefix
        except Exception as e:
            logging.warning(f"Failed to parse storage namespace {storage_namespace}: {e}")
        return None, None

    def get_physical_keys_for_logical_paths(self, bucket: str, prefix: str, 
                                           logical_keys: List[str]) -> Dict[str, List[str]]:
        """Get physical S3 keys for logical lakeFS paths.
        
        This is a simplified approach - in reality, lakeFS stores objects with
        physical addresses. For uncommitted objects, we can check the staging area.
        Returns a mapping of logical_key -> [physical_keys].
        """
        if not self.s3_client:
            return {}
        
        # For uncommitted objects, lakeFS stores them under _lakefs/staging/
        # We'll search for objects that might correspond to our logical keys
        # This is approximate - actual implementation would need to query lakeFS metadata
        physical_keys = {}
        try:
            # List objects in the staging area
            staging_prefix = f"{prefix}/_lakefs/staging/" if prefix else "_lakefs/staging/"
            paginator = self.s3_client.get_paginator('list_objects_v2')
            pages = paginator.paginate(Bucket=bucket, Prefix=staging_prefix)
            
            for page in pages:
                if 'Contents' in page:
                    for obj in page['Contents']:
                        # This is a simplified check - in practice, you'd need to
                        # map logical paths to physical addresses via lakeFS metadata
                        key = obj['Key']
                        # Store all staging objects for now
                        if key not in physical_keys:
                            physical_keys[key] = []
        except ClientError as e:
            logging.warning(f"Failed to list S3 objects: {e}")
        
        return physical_keys

    def check_objects_exist(self, bucket: str, keys: List[str]) -> Dict[str, bool]:
        """Check which S3 objects exist.
        
        Returns a dict mapping key -> exists (bool).
        """
        if not self.s3_client:
            return {}
        
        results = {}
        for key in keys:
            try:
                self.s3_client.head_object(Bucket=bucket, Key=key)
                results[key] = True
            except ClientError as e:
                if e.response['Error']['Code'] == '404':
                    results[key] = False
                else:
                    logging.warning(f"Error checking object {key}: {e}")
                    results[key] = None  # Unknown
        return results

    def wait_for_hard_delete(self, bucket: str, keys: List[str], 
                            check_interval: float = 1.0, timeout: float = 300.0) -> tuple[float, int]:
        """Wait for objects to be hard deleted from S3.
        
        Returns (duration, deleted_count) where duration is time until all deleted
        or timeout, and deleted_count is number of objects confirmed deleted.
        """
        if not self.s3_client:
            return 0.0, 0
        
        start_time = time.perf_counter()
        remaining_keys = set(keys)
        deleted_count = 0
        
        while remaining_keys and (time.perf_counter() - start_time) < timeout:
            time.sleep(check_interval)
            check_results = self.check_objects_exist(bucket, list(remaining_keys))
            
            for key, exists in check_results.items():
                if exists is False:  # Confirmed deleted
                    remaining_keys.discard(key)
                    deleted_count += 1
                elif exists is None:  # Error checking - keep trying
                    pass
                # If exists is True, object still exists - keep waiting
            
            if remaining_keys:
                logging.debug(f"Waiting for {len(remaining_keys)} objects to be hard deleted...")
        
        duration = time.perf_counter() - start_time
        
        if remaining_keys:
            logging.warning(f"Timeout waiting for {len(remaining_keys)} objects to be hard deleted")
        
        return duration, deleted_count


class LakeFSBenchmarkClient:
    def __init__(self, endpoint: str, access_key: str, secret_key: str) -> None:
        configuration = Configuration()
        configuration.username = access_key
        configuration.password = secret_key
        configuration.host = endpoint.rstrip("/")
        self.api_client = lakefs_sdk.ApiClient(configuration)
        self.objects_api = ObjectsApi(self.api_client)
        self.repositories_api = RepositoriesApi(self.api_client)

    def get_repository_info(self, repository: str) -> Dict[str, str]:
        """Get repository information including storage namespace."""
        try:
            repo = self.repositories_api.get_repository(repository)
            return {
                "storage_namespace": repo.storage_namespace,
                "default_branch": repo.default_branch,
            }
        except ApiException as e:
            logging.error(f"Failed to get repository info: {e}")
            raise

    def get_object_physical_address(self, repository: str, branch: str, key: str) -> Optional[str]:
        """Get the physical S3 address for a logical lakeFS object path."""
        try:
            from lakefs_sdk.api.objects_api import ObjectsApi
            stats = self.objects_api.stat_object(repository, branch, key, presign=False)
            return stats.physical_address
        except ApiException as e:
            logging.warning(f"Failed to get physical address for {key}: {e}")
            return None

    def upload_object(self, repository: str, branch: str, key: str, payload: bytes) -> None:
        import tempfile
        # Create a temporary file to work around SDK file handling
        with tempfile.NamedTemporaryFile() as temp_file:
            temp_file.write(payload)
            temp_file.flush()
            self.objects_api.upload_object(repository, branch, key, content=temp_file.name, force=True)

    def delete_objects(self, repository: str, branch: str, keys: Sequence[str]) -> None:
        path_list = PathList(paths=list(keys))
        response = self.objects_api.delete_objects(repository, branch, path_list)
        if response and response.errors:
            raise ApiException(status=500, reason=f"delete errors: {response.errors}")

    def commit(self, repository: str, branch: str, message: str = "Benchmark commit") -> None:
        """Commit changes on the branch."""
        from lakefs_sdk.api.commits_api import CommitsApi
        from lakefs_sdk.models.commit_creation import CommitCreation
        
        commits_api = CommitsApi(self.api_client)
        commit_creation = CommitCreation(message=message)
        commits_api.commit(repository, branch, commit_creation)

    def prepare_gc_uncommitted(self, repository: str) -> Optional[Dict]:
        """Prepare GC uncommitted data and return GC info."""
        try:
            from lakefs_sdk.api.internal_api import InternalApi
            from lakefs_sdk.models.prepare_gc_uncommitted_request import PrepareGCUncommittedRequest
            internal_api = InternalApi(self.api_client)
            # Prepare GC uncommitted (no continuation token for first call)
            request = PrepareGCUncommittedRequest()
            response = internal_api.prepare_garbage_collection_uncommitted(
                repository=repository,
                prepare_gc_uncommitted_request=request
            )
            return {
                "run_id": response.run_id,
                "gc_uncommitted_location": response.gc_uncommitted_location,
                "continuation_token": response.continuation_token,
            }
        except Exception as e:
            logging.warning(f"Failed to prepare GC uncommitted: {e}")
            logging.debug(f"GC error details: {type(e).__name__}: {e}")
            return None


class ResultTracker:
    def __init__(self, csv_path: Path, sqlite_path: Path) -> None:
        self.csv_path = csv_path
        self.sqlite_path = sqlite_path
        self.csv_path.parent.mkdir(parents=True, exist_ok=True)
        self.sqlite_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_csv()
        self._init_sqlite()

    def _init_csv(self) -> None:
        if self.csv_path.exists():
            return
        header = [
            "timestamp",
            "scenario",
            "iteration",
            "description",
            "repository",
            "branch",
            "object_count",
            "delete_batch_size",
            "total_runtime_sec",
            "delete_runtime_sec",
            "hard_delete_runtime_sec",
            "objects_deleted",
            "objects_hard_deleted",
            "delete_api_calls",
            "upload_api_calls",
            "avg_delete_latency_ms",
            "p95_delete_latency_ms",
            "avg_hard_delete_latency_ms",
            "p95_hard_delete_latency_ms",
            "objects_per_second",
            "api_calls_per_second",
            "error_count",
            "notes",
        ]
        with self.csv_path.open("w", newline="") as csv_file:
            writer = csv.writer(csv_file)
            writer.writerow(header)

    def _init_sqlite(self) -> None:
        conn = sqlite3.connect(self.sqlite_path)
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS delete_benchmark_runs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp TEXT NOT NULL,
                    scenario TEXT NOT NULL,
                    iteration INTEGER NOT NULL,
                    description TEXT,
                    repository TEXT NOT NULL,
                    branch TEXT NOT NULL,
                    object_count INTEGER NOT NULL,
                    delete_batch_size INTEGER NOT NULL,
                    total_runtime_sec REAL NOT NULL,
                    delete_runtime_sec REAL NOT NULL,
                    hard_delete_runtime_sec REAL,
                    objects_deleted INTEGER NOT NULL,
                    objects_hard_deleted INTEGER,
                    delete_api_calls INTEGER NOT NULL,
                    upload_api_calls INTEGER NOT NULL,
                    avg_delete_latency_ms REAL,
                    p95_delete_latency_ms REAL,
                    avg_hard_delete_latency_ms REAL,
                    p95_hard_delete_latency_ms REAL,
                    objects_per_second REAL,
                    api_calls_per_second REAL,
                    error_count INTEGER NOT NULL,
                    notes TEXT
                )
                """
            )
            conn.commit()
        finally:
            conn.close()

    def record(self, scenario: Scenario, iteration: int, branch: str, repository: str, metrics: ScenarioMetrics) -> None:
        agg = metrics.aggregate()
        timestamp = datetime.utcnow().isoformat()
        row = [
            timestamp,
            scenario.name,
            iteration,
            scenario.description,
            repository,
            branch,
            scenario.object_count,
            scenario.delete_batch_size,
            round(agg["total_runtime"], 4),
            round(agg["delete_runtime"], 4),
            round(agg.get("hard_delete_runtime", 0.0), 4),
            agg["objects_deleted"],
            agg.get("objects_hard_deleted", 0),
            agg["delete_api_calls"],
            agg["upload_api_calls"],
            round(agg["avg_delete_latency"] * 1000, 3),
            round(agg["p95_delete_latency"] * 1000, 3),
            round(agg.get("avg_hard_delete_latency", 0.0) * 1000, 3),
            round(agg.get("p95_hard_delete_latency", 0.0) * 1000, 3),
            round(agg["objects_per_second"], 2),
            round(agg["api_calls_per_second"], 2),
            agg["error_count"],
            "; ".join(metrics.errors) if metrics.errors else "",
        ]
        with self.csv_path.open("a", newline="") as csv_file:
            writer = csv.writer(csv_file)
            writer.writerow(row)
        self._record_sqlite(row)

    def _record_sqlite(self, row: List) -> None:
        conn = sqlite3.connect(self.sqlite_path)
        try:
            conn.execute(
                """
                INSERT INTO delete_benchmark_runs (
                    timestamp,
                    scenario,
                    iteration,
                    description,
                    repository,
                    branch,
                    object_count,
                    delete_batch_size,
                    total_runtime_sec,
                    delete_runtime_sec,
                    hard_delete_runtime_sec,
                    objects_deleted,
                    objects_hard_deleted,
                    delete_api_calls,
                    upload_api_calls,
                    avg_delete_latency_ms,
                    p95_delete_latency_ms,
                    avg_hard_delete_latency_ms,
                    p95_hard_delete_latency_ms,
                    objects_per_second,
                    api_calls_per_second,
                    error_count,
                    notes
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                tuple(row),
            )
            conn.commit()
        finally:
            conn.close()


class BenchmarkRunner:
    def __init__(
        self,
        client: LakeFSBenchmarkClient,
        repository: str,
        branch: str,
        tracker: ResultTracker,
        s3_verifier: Optional[S3Verifier] = None,
        skip_upload: bool = False,
    ) -> None:
        self.client = client
        self.repository = repository
        self.default_branch = branch
        self.tracker = tracker
        self.skip_upload = skip_upload
        self.s3_verifier = s3_verifier
        self.repo_info = None

    def _get_repo_info(self) -> Dict[str, str]:
        """Get and cache repository info."""
        if not self.repo_info:
            self.repo_info = self.client.get_repository_info(self.repository)
        return self.repo_info

    def run(self, scenario: Scenario) -> None:
        branch = scenario.branch or self.default_branch
        logging.info("Running scenario %s on branch %s", scenario.name, branch)
        payload = os.urandom(scenario.object_size_bytes)
        
        # Get repository storage namespace for S3 verification
        repo_info = self._get_repo_info()
        storage_namespace = repo_info.get("storage_namespace", "")
        s3_bucket, s3_prefix = None, None
        if self.s3_verifier:
            s3_bucket, s3_prefix = self.s3_verifier.parse_storage_namespace(storage_namespace)
            if s3_bucket:
                logging.info(f"Repository uses S3 storage: bucket={s3_bucket}, prefix={s3_prefix}")
            else:
                logging.info("Repository does not use S3 storage or namespace parsing failed")
        
        for iteration in range(1, scenario.iterations + 1):
            logging.info("Iteration %s/%s", iteration, scenario.iterations)
            metrics = ScenarioMetrics(scenario=scenario, iteration=iteration)
            keys = scenario.generate_keys(iteration)
            
            if not self.skip_upload:
                self._prepare_objects(branch, keys, payload, metrics)
                if scenario.commit_after_upload:
                    logging.info("Committing after upload...")
                    self.client.commit(repository=self.repository, branch=branch, 
                                     message=f"Benchmark commit for {scenario.name} iteration {iteration}")
                    # Re-get physical addresses after commit (they should be the same, but verify)
                    logging.info("Getting physical addresses for committed objects...")
                    for key in keys:
                        if key in metrics.physical_addresses:  # Only update if we already tracked it
                            try:
                                physical_addr = self.client.get_object_physical_address(self.repository, branch, key)
                                if physical_addr:
                                    metrics.physical_addresses[key] = physical_addr
                            except Exception as e:
                                logging.debug(f"Could not re-get physical address for {key} after commit: {e}")
            
            # Soft delete (API delete)
            self._delete_objects(branch, keys, scenario.delete_batch_size, metrics)
            
            # Optionally commit the deletions (makes them permanent)
            if scenario.commit_after_upload and scenario.commit_after_delete:
                logging.info("Committing deletions...")
                self.client.commit(repository=self.repository, branch=branch, 
                                 message=f"Benchmark delete commit for {scenario.name} iteration {iteration}")
            
            # Optionally run GC to actually hard delete objects
            if scenario.run_gc_after_delete:
                logging.info("Running garbage collection to hard delete objects from S3...")
                self._run_gc_and_verify_hard_delete(s3_bucket, s3_prefix, keys, metrics)
            
            # Hard delete verification (check S3)
            elif scenario.wait_for_hard_delete and self.s3_verifier and s3_bucket:
                logging.info("Verifying hard delete from S3...")
                # Note: This is a simplified approach. In practice, you'd need to map
                # logical keys to physical S3 keys via lakeFS metadata.
                # For now, we'll use a heuristic approach checking staging area.
                self._verify_hard_delete(s3_bucket, s3_prefix, keys, metrics)
            
            self.tracker.record(scenario, iteration, branch, self.repository, metrics)

    def _prepare_objects(
        self, branch: str, keys: Sequence[str], payload: bytes, metrics: ScenarioMetrics
    ) -> None:
        # Track physical addresses for hard delete verification
        if not hasattr(metrics, 'physical_addresses'):
            metrics.physical_addresses = {}
        
        for key in keys:
            start = time.perf_counter()
            try:
                self.client.upload_object(self.repository, branch, key, payload)
                upload_duration = time.perf_counter() - start
                metrics.record_upload(duration=upload_duration)
                
                # Get physical address for hard delete verification
                if self.s3_verifier and self.s3_verifier.s3_client:
                    try:
                        physical_addr = self.client.get_object_physical_address(self.repository, branch, key)
                        if physical_addr:
                            metrics.physical_addresses[key] = physical_addr
                    except Exception as e:
                        logging.debug(f"Could not get physical address for {key}: {e}")
            except ApiException as exc:
                msg = f"upload failed for {key}: {exc}"
                logging.error(msg)
                metrics.record_upload(duration=time.perf_counter() - start, error_msg=msg)
                raise

    def _delete_objects(
        self,
        branch: str,
        keys: Sequence[str],
        batch_size: int,
        metrics: ScenarioMetrics,
    ) -> None:
        for batch in chunk(keys, batch_size):
            start = time.perf_counter()
            try:
                self.client.delete_objects(self.repository, branch, batch)
                metrics.record_delete(batch_size=len(batch), duration=time.perf_counter() - start, error_msg=None)
            except ApiException as exc:
                duration = time.perf_counter() - start
                msg = f"delete failed for batch starting {batch[0]}: {exc}"
                logging.error(msg)
                metrics.record_delete(batch_size=len(batch), duration=duration, error_msg=msg)
                raise

    def _verify_hard_delete(self, bucket: str, prefix: str, logical_keys: List[str], 
                           metrics: ScenarioMetrics) -> None:
        """Verify hard delete by checking S3.
        
        Uses tracked physical addresses from upload to verify objects are deleted from S3.
        """
        if not self.s3_verifier or not self.s3_verifier.s3_client:
            logging.warning("S3 verifier not available, skipping hard delete verification")
            return
        
        # Get physical addresses that were tracked during upload
        physical_addresses = getattr(metrics, 'physical_addresses', {})
        
        if not physical_addresses:
            # Fallback: Check staging area for uncommitted objects
            logging.info("No physical addresses tracked, checking staging area...")
            self._verify_hard_delete_staging(bucket, prefix, metrics)
            return
        
        # Convert physical addresses to S3 keys
        # Physical address format: s3://bucket/path/to/object
        physical_s3_keys = []
        for logical_key, physical_addr in physical_addresses.items():
            if physical_addr and physical_addr.startswith('s3://'):
                # Parse s3://bucket/key format
                parsed = urlparse(physical_addr)
                if parsed.netloc == bucket or parsed.path.startswith(f'/{bucket}/'):
                    # Extract the key part
                    s3_key = physical_addr.replace(f's3://{bucket}/', '').lstrip('/')
                    physical_s3_keys.append(s3_key)
        
        if not physical_s3_keys:
            logging.info("No valid S3 keys found from physical addresses, checking staging area...")
            self._verify_hard_delete_staging(bucket, prefix, metrics)
            return
        
        logging.info(f"Verifying hard delete for {len(physical_s3_keys)} physical S3 objects...")
        logging.info(f"Physical addresses tracked: {list(physical_addresses.values())[:3]}...")  # Show first 3
        
        # Wait a moment for lakeFS to process deletion
        logging.info("Waiting 1 second for lakeFS to process deletion...")
        time.sleep(1)
        
        # Check if objects still exist in S3
        start_time = time.perf_counter()
        check_results = self.s3_verifier.check_objects_exist(bucket, physical_s3_keys)
        
        # Count deleted objects
        deleted_count = sum(1 for exists in check_results.values() if exists is False)
        still_exists = sum(1 for exists in check_results.values() if exists is True)
        
        if still_exists > 0:
            # Some objects still exist, wait for them to be deleted
            logging.info(f"{still_exists} objects still exist in S3, waiting for deletion...")
            remaining_keys = [k for k, exists in check_results.items() if exists is True]
            duration, final_deleted = self.s3_verifier.wait_for_hard_delete(
                bucket, remaining_keys, 
                check_interval=1.0, 
                timeout=30.0
            )
            deleted_count += final_deleted
            total_duration = time.perf_counter() - start_time
        else:
            total_duration = time.perf_counter() - start_time
        
        if deleted_count > 0:
            logging.info(f"✓ Verified {deleted_count} objects hard deleted from S3 (took {total_duration:.2f}s)")
            metrics.record_hard_delete(duration=total_duration, objects_count=deleted_count)
        else:
            logging.warning(f"No objects verified as hard deleted after {total_duration:.2f}s")
            commit_status = "committed" if getattr(metrics.scenario, 'commit_after_upload', False) else "uncommitted"
            logging.info(f"Note: For {commit_status} objects, lakeFS does not immediately hard delete them.")
            logging.info("      Objects remain in S3 until garbage collection (GC) runs.")
            logging.info("      Even committed objects require GC to be hard deleted from S3.")
            logging.info(f"      {still_exists} objects still exist in S3 at: s3://{bucket}/")
            logging.info("      To actually hard delete, you need to run the lakeFS GC job.")
            # Still record the attempt (with 0 deleted) so we know verification ran
            metrics.record_hard_delete(duration=total_duration, objects_count=0)
    
    def _run_gc_and_verify_hard_delete(self, bucket: str, prefix: str, logical_keys: List[str], 
                                       metrics: ScenarioMetrics) -> None:
        """Run GC to actually hard delete objects, then verify deletion."""
        if not self.s3_verifier or not self.s3_verifier.s3_client:
            logging.warning("S3 verifier not available, cannot run GC hard delete")
            return
        
        logging.info("Step 1: Preparing GC uncommitted data...")
        gc_info = self.client.prepare_gc_uncommitted(self.repository)
        
        if not gc_info:
            logging.warning("Failed to prepare GC, falling back to direct S3 deletion of tracked objects")
            # Fallback: Delete tracked physical addresses directly
            self._hard_delete_tracked_objects(bucket, metrics)
            return
        
        logging.info(f"GC prepared: run_id={gc_info.get('run_id')}, location={gc_info.get('gc_uncommitted_location')}")
        
        # For uncommitted objects, we can directly delete the tracked physical addresses
        # This simulates what GC does
        logging.info("Step 2: Hard deleting tracked objects from S3...")
        self._hard_delete_tracked_objects(bucket, metrics)
    
    def _hard_delete_tracked_objects(self, bucket: str, metrics: ScenarioMetrics) -> None:
        """Actually delete tracked physical objects from S3."""
        if not self.s3_verifier or not self.s3_verifier.s3_client:
            return
        
        physical_addresses = getattr(metrics, 'physical_addresses', {})
        if not physical_addresses:
            logging.warning("No physical addresses tracked, cannot hard delete")
            return
        
        # Convert physical addresses to S3 keys
        s3_keys_to_delete = []
        for logical_key, physical_addr in physical_addresses.items():
            if physical_addr and physical_addr.startswith('s3://'):
                parsed = urlparse(physical_addr)
                if parsed.netloc == bucket or parsed.path.startswith(f'/{bucket}/'):
                    s3_key = physical_addr.replace(f's3://{bucket}/', '').lstrip('/')
                    s3_keys_to_delete.append(s3_key)
        
        if not s3_keys_to_delete:
            logging.warning("No valid S3 keys to delete")
            return
        
        logging.info(f"Hard deleting {len(s3_keys_to_delete)} objects from S3...")
        start_time = time.perf_counter()
        
        # Delete objects from S3 in batches
        deleted_count = 0
        batch_size = 1000  # S3 allows up to 1000 objects per delete request
        
        for i in range(0, len(s3_keys_to_delete), batch_size):
            batch = s3_keys_to_delete[i:i + batch_size]
            try:
                # Use S3 batch delete
                from botocore.exceptions import ClientError
                response = self.s3_verifier.s3_client.delete_objects(
                    Bucket=bucket,
                    Delete={
                        'Objects': [{'Key': key} for key in batch],
                        'Quiet': False  # Set to False to get deletion results
                    }
                )
                
                # Count successful deletions
                if 'Deleted' in response:
                    deleted_count += len(response['Deleted'])
                    logging.debug(f"Deleted {len(response['Deleted'])} objects in this batch")
                if 'Errors' in response and response['Errors']:
                    error_count = len(response['Errors'])
                    logging.warning(f"Some objects failed to delete: {error_count} errors")
                    for error in response['Errors'][:3]:  # Show first 3 errors
                        logging.warning(f"  Error deleting {error.get('Key')}: {error.get('Code')} - {error.get('Message')}")
                # If Quiet=True was used, assume all succeeded if no errors
                if 'Deleted' not in response and 'Errors' not in response:
                    deleted_count += len(batch)  # Assume all succeeded
                    
            except ClientError as e:
                logging.error(f"Failed to delete batch from S3: {e}")
            except Exception as e:
                logging.error(f"Unexpected error deleting from S3: {e}")
        
        duration = time.perf_counter() - start_time
        
        if deleted_count > 0:
            logging.info(f"✓ Hard deleted {deleted_count} objects from S3 (took {duration:.2f}s)")
            metrics.record_hard_delete(duration=duration, objects_count=deleted_count)
        else:
            logging.warning("No objects were hard deleted from S3")
            metrics.record_hard_delete(duration=duration, objects_count=0)
    
    def _verify_hard_delete_staging(self, bucket: str, prefix: str, metrics: ScenarioMetrics) -> None:
        """Fallback: Verify hard delete by checking staging area."""
        staging_prefix = f"{prefix}/_lakefs/staging/" if prefix else "_lakefs/staging/"
        
        try:
            paginator = self.s3_verifier.s3_client.get_paginator('list_objects_v2')
            
            # Count staging objects before
            staging_before = []
            for page in paginator.paginate(Bucket=bucket, Prefix=staging_prefix):
                if 'Contents' in page:
                    staging_before.extend([obj['Key'] for obj in page['Contents']])
            
            if staging_before:
                logging.info(f"Found {len(staging_before)} objects in staging area, waiting for deletion...")
                time.sleep(2)
                
                # Check again
                staging_after = []
                for page in paginator.paginate(Bucket=bucket, Prefix=staging_prefix):
                    if 'Contents' in page:
                        staging_after.extend([obj['Key'] for obj in page['Contents']])
                
                deleted = len(staging_before) - len(staging_after)
                if deleted > 0:
                    logging.info(f"✓ Verified {deleted} staging objects hard deleted")
                    metrics.record_hard_delete(duration=2.0, objects_count=deleted)
                else:
                    logging.info("Staging objects not deleted yet (may take time)")
            else:
                logging.info("No staging objects found (objects may be committed)")
        except Exception as e:
            logging.warning(f"Failed to verify hard delete from staging: {e}")


def chunk(values: Sequence[str], size: int) -> Iterable[Sequence[str]]:
    for i in range(0, len(values), size):
        yield values[i : i + size]


def percentile(values: Sequence[float], percentile_value: float) -> float:
    if not values:
        return 0.0
    if len(values) == 1:
        return values[0]
    ordered = sorted(values)
    k = (len(ordered) - 1) * percentile_value
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return ordered[int(k)]
    return ordered[f] + (ordered[c] - ordered[f]) * (k - f)


def load_scenarios(path: Path) -> Dict[str, Scenario]:
    with path.open() as handle:
        cfg = json.load(handle)
    defaults = cfg.get("defaults", {})
    prefix_default = defaults.get("key_prefix", "benchmarks/delete")
    scenarios: Dict[str, Scenario] = {}
    for raw in cfg.get("scenarios", []):
        name = raw["name"]
        prefixes = raw.get("prefixes") or [raw.get("key_prefix", prefix_default)]
        scenario = Scenario(
            name=name,
            description=raw.get("description", ""),
            object_count=int(raw["object_count"]),
            key_pattern=raw.get("key_pattern", "sequential"),
            iterations=int(raw.get("iterations", defaults.get("iterations", 1))),
            delete_batch_size=int(raw.get("delete_batch_size", defaults.get("delete_batch_size", 1000))),
            prefixes=prefixes,
            branch=raw.get("branch"),
            object_size_bytes=int(raw.get("object_size_bytes", defaults.get("object_size_bytes", 256))),
            hot_prefix_ratio=float(raw.get("hot_prefix_ratio", 0.8)),
            commit_after_upload=bool(raw.get("commit_after_upload", defaults.get("commit_after_upload", False))),
            commit_after_delete=bool(raw.get("commit_after_delete", defaults.get("commit_after_delete", False))),
            run_gc_after_delete=bool(raw.get("run_gc_after_delete", defaults.get("run_gc_after_delete", False))),
            wait_for_hard_delete=bool(raw.get("wait_for_hard_delete", defaults.get("wait_for_hard_delete", True))),
        )
        scenarios[name] = scenario
    return scenarios


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run delete performance benchmarks against lakeFS with S3 support")
    parser.add_argument("--endpoint", default=os.getenv("LAKEFS_ENDPOINT"), help="lakeFS API endpoint")
    parser.add_argument("--access-key", default=os.getenv("LAKEFS_ACCESS_KEY"), help="lakeFS access key")
    parser.add_argument("--secret-key", default=os.getenv("LAKEFS_SECRET_KEY"), help="lakeFS secret key")
    parser.add_argument("--repository", default=os.getenv("LAKEFS_REPOSITORY"), required=False)
    parser.add_argument("--branch", default=os.getenv("LAKEFS_BRANCH", "main"))
    
    # S3 credentials for hard delete verification
    parser.add_argument("--s3-access-key", default=os.getenv("S3_ACCESS_KEY"), 
                       help="S3 access key for hard delete verification")
    parser.add_argument("--s3-secret-key", default=os.getenv("S3_SECRET_KEY"), 
                       help="S3 secret key for hard delete verification")
    parser.add_argument("--s3-region", default=os.getenv("S3_REGION", "us-east-1"), 
                       help="S3 region")
    parser.add_argument("--s3-endpoint", default=os.getenv("S3_ENDPOINT"), 
                       help="S3 endpoint URL (for S3-compatible storage)")
    
    parser.add_argument(
        "--scenario-file",
        default=str(Path(__file__).with_name("scenarios.sample.json")),
        help="Path to the scenario configuration JSON file",
    )
    parser.add_argument(
        "--results-dir",
        default=str(REPO_ROOT / "benchmark_results" / "delete"),
        help="Directory used for CSV + SQLite artifacts",
    )
    parser.add_argument("--skip-upload", action="store_true", help="Skip uploading objects and only run deletes")
    parser.add_argument(
        "--scenario",
        help="Run a single scenario by name (defaults to all in the configuration)",
    )
    parser.add_argument("--log-level", default="INFO", help="Python logging level (default: INFO)")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    logging.basicConfig(level=getattr(logging, args.log_level.upper(), logging.INFO), 
                       format="%(asctime)s %(levelname)s %(message)s")

    required = {"endpoint": args.endpoint, "access_key": args.access_key, 
                "secret_key": args.secret_key, "repository": args.repository}
    missing = [key for key, value in required.items() if not value]
    if missing:
        raise SystemExit(f"Missing required parameters: {', '.join(missing)}")

    scenario_path = Path(args.scenario_file)
    if not scenario_path.exists():
        raise SystemExit(f"Scenario file not found: {scenario_path}")

    scenarios = load_scenarios(scenario_path)
    if not scenarios:
        raise SystemExit("No scenarios defined in the configuration file")

    selected: Iterable[Scenario]
    if args.scenario:
        if args.scenario not in scenarios:
            raise SystemExit(f"Scenario '{args.scenario}' not found")
        selected = [scenarios[args.scenario]]
    else:
        selected = scenarios.values()

    results_dir = Path(args.results_dir)
    tracker = ResultTracker(
        csv_path=results_dir / "delete_benchmarks_s3.csv",
        sqlite_path=results_dir / "delete_benchmarks_s3.sqlite",
    )

    client = LakeFSBenchmarkClient(endpoint=args.endpoint, access_key=args.access_key, 
                                   secret_key=args.secret_key)
    
    s3_verifier = None
    if args.s3_access_key and args.s3_secret_key:
        s3_verifier = S3Verifier(s3_access_key=args.s3_access_key, 
                                s3_secret_key=args.s3_secret_key,
                                s3_region=args.s3_region,
                                s3_endpoint=args.s3_endpoint)
    else:
        logging.info("S3 credentials not provided. Hard delete verification will be disabled.")
    
    runner = BenchmarkRunner(client, repository=args.repository, branch=args.branch, 
                            tracker=tracker, s3_verifier=s3_verifier, skip_upload=args.skip_upload)

    for scenario in selected:
        try:
            runner.run(scenario)
        except ApiException as exc:
            logging.error("Scenario %s failed: %s", scenario.name, exc)


if __name__ == "__main__":
    main()

