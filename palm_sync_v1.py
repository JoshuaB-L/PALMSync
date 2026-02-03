#!/usr/bin/env python3
"""
Enhanced PALM Simulation Data Synchronization and Merging Tool

This script provides robust, high-performance synchronization of PALM simulation 
output files with atomic operations, corruption detection, comprehensive 
progress tracking, and granular file group control.

Author: Enhanced PALM Sync Tool
Version: 3.1.0 - Optimized merge implementation
"""

import os
import sys
import time
import json
import yaml
import shutil
import logging
import hashlib
import argparse
import psutil
import tempfile
import numpy as np
import xarray as xr
import dask
import dask.array as da
from pathlib import Path
from datetime import datetime
from typing import Dict, List, Set, Tuple, Optional, Any, Union
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
from logging.handlers import RotatingFileHandler
from dataclasses import dataclass, asdict, field
from functools import partial
import warnings
import signal
import re
import threading
from contextlib import contextmanager
import fcntl
from rich.console import Console
from rich.progress import (
    Progress, TaskID, SpinnerColumn, TextColumn, BarColumn, 
    TimeRemainingColumn, FileSizeColumn, TotalFileSizeColumn,
    TransferSpeedColumn, TimeElapsedColumn
)
from rich.table import Table
from rich.panel import Panel
from rich.text import Text
from rich.live import Live
from rich import box

# Suppress warnings
warnings.filterwarnings('ignore', category=RuntimeWarning)
warnings.filterwarnings('ignore', category=FutureWarning)
warnings.filterwarnings('ignore', category=UserWarning)


@dataclass
class FileInfo:
    """Information about a file to be synced or merged."""
    source_path: Path
    dest_path: Path
    size: int
    mtime: float
    checksum: Optional[str] = None
    status: str = "pending"  # pending, synced, failed, skipped
    file_group: Optional[str] = None  # File group name (e.g., "3d", "av_xy")
    is_child: bool = False  # True if N02 file


@dataclass
class MergeInfo:
    """Information about files to be merged."""
    base_name: str
    input_files: List[Path]
    output_file: Path
    total_size: int
    status: str = "pending"  # pending, merged, failed, skipped, corrupted, partial
    last_attempt: Optional[float] = None
    expected_timesteps: Optional[int] = None
    actual_timesteps: Optional[int] = None
    file_group: Optional[str] = None  # File group name
    is_child: bool = False  # True if N02 file
    timesteps_per_file: Optional[int] = None  # Actual timesteps per input file


@dataclass
class MergeState:
    """State information for incremental merging."""
    merged_files: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    file_checksums: Dict[str, str] = field(default_factory=dict)
    last_sync_time: float = field(default_factory=lambda: time.time())
    file_time_coverage: Dict[str, Dict[str, Any]] = field(default_factory=dict)


class FileOperationError(Exception):
    """Custom exception for file operation errors."""
    pass


class CorruptionDetectedError(Exception):
    """Custom exception for detected file corruption."""
    pass


@contextmanager
def file_lock(file_path: Path):
    """Context manager for file locking."""
    lock_file = file_path.with_suffix(file_path.suffix + '.lock')
    try:
        with open(lock_file, 'w') as f:
            fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            yield
    except IOError:
        raise FileOperationError(f"File is locked: {file_path}")
    finally:
        if lock_file.exists():
            lock_file.unlink()


class PALMSyncTool:
    """Enhanced PALM simulation data synchronization and merging tool."""
    
    def __init__(self, config_path: str):
        """Initialize the sync tool with configuration."""
        self.config = self._load_config(config_path)
        self.console = Console()
        self.setup_logging()
        self.setup_paths()
        self.merge_state = self._load_merge_state()
        self.metrics = {
            'start_time': time.time(), 
            'files_synced': 0, 
            'bytes_transferred': 0,
            'files_merged': 0,
            'merge_errors': 0,
            'sync_errors': 0,
            'restart_files_synced': 0,
            'restart_bytes_transferred': 0
        }
        self._stop_requested = False
        self._lock = threading.Lock()
        
        # Setup signal handlers
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
        
        # Configure dask for optimal performance
        self._configure_dask()
        
        # Progress tracking
        self.sync_progress = None
        self.merge_progress = None
        
        # Clean up any orphaned temporary files from previous runs
        self._initial_cleanup()
        
        # Initialize file group configuration
        self._initialize_file_group_config()
    
    def _initialize_file_group_config(self):
        """Initialize file group configuration with defaults if not present."""
        if 'output_file_groups' not in self.config:
            self.config['output_file_groups'] = {
                'parent': {
                    'sync_mode': 'all',
                    'sync_list': [],
                    'merge_mode': 'all',
                    'merge_list': []
                },
                'child': {
                    'sync_mode': 'all',
                    'sync_list': [],
                    'merge_mode': 'all',
                    'merge_list': []
                },
                'timesteps_per_file': {
                    'default': 3,
                    '3d': 4,
                    'av_surf': 'all'
                }
            }
        
        # Ensure all required subsections exist
        file_groups = self.config['output_file_groups']
        for section in ['parent', 'child']:
            if section not in file_groups:
                file_groups[section] = {
                    'sync_mode': 'all',
                    'sync_list': [],
                    'merge_mode': 'all',
                    'merge_list': []
                }
            else:
                # Ensure all fields exist
                for field in ['sync_mode', 'sync_list', 'merge_mode', 'merge_list']:
                    if field not in file_groups[section]:
                        if field.endswith('_mode'):
                            file_groups[section][field] = 'all'
                        else:
                            file_groups[section][field] = []
        
        if 'timesteps_per_file' not in file_groups:
            file_groups['timesteps_per_file'] = {
                'default': 3,
                '3d': 4,
                'av_surf': 'all'
            }
    
    def _extract_file_group(self, filename: str) -> Tuple[str, bool]:
        """
        Extract file group name and child status from filename.
        
        Args:
            filename: Name of the file
            
        Returns:
            Tuple of (file_group, is_child)
        """
        # Remove case prefix and numeric suffix
        parts = filename.split('_')
        
        # Check if this is a child file (N02)
        is_child = '_N02' in filename
        
        # Find the file group by removing case prefix and suffixes
        # Pattern: case_name_[file_group][_N02][.###].nc
        base_name = Path(filename).stem  # Remove .nc
        base_name = re.sub(r'\.\d{3}$', '', base_name)  # Remove .### suffix
        
        # Remove N02 suffix if present
        if base_name.endswith('_N02'):
            base_name = base_name[:-4]
        
        # Extract file group from the remaining part
        # Find where the case name ends
        for case in self.config['simulation_cases']:
            if base_name.startswith(case + '_'):
                file_group = base_name[len(case) + 1:]
                return file_group, is_child
        
        # Fallback - use the base name
        return base_name, is_child
    
    def _should_sync_file_group(self, file_group: str, is_child: bool) -> bool:
        """
        Check if a file group should be synced based on configuration.
        
        Args:
            file_group: Name of the file group (e.g., "3d", "av_xy")
            is_child: True if this is a child (N02) file
            
        Returns:
            True if the file group should be synced
        """
        section = 'child' if is_child else 'parent'
        sync_config = self.config['output_file_groups'][section]
        
        mode = sync_config.get('sync_mode', 'all')
        if mode == 'all':
            return True
        elif mode == 'list':
            sync_list = sync_config.get('sync_list', [])
            return file_group in sync_list
        else:
            self.logger.warning(f"Unknown sync mode '{mode}' for {section} files")
            return True
    
    def _should_merge_file_group(self, file_group: str, is_child: bool) -> bool:
        """
        Check if a file group should be merged based on configuration.
        
        Args:
            file_group: Name of the file group (e.g., "3d", "av_xy")
            is_child: True if this is a child (N02) file
            
        Returns:
            True if the file group should be merged
        """
        section = 'child' if is_child else 'parent'
        merge_config = self.config['output_file_groups'][section]
        
        mode = merge_config.get('merge_mode', 'all')
        if mode == 'all':
            return True
        elif mode == 'list':
            merge_list = merge_config.get('merge_list', [])
            return file_group in merge_list
        else:
            self.logger.warning(f"Unknown merge mode '{mode}' for {section} files")
            return True
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals gracefully."""
        self.logger.info(f"Received signal {signum}, initiating graceful shutdown...")
        self._stop_requested = True
    
    def _initial_cleanup(self):
        """Perform initial cleanup of orphaned temporary files from previous runs."""
        self.logger.info("Performing initial cleanup of temporary files...")
        
        # Clean up temporary files in all case directories
        for case in self.config['simulation_cases']:
            merged_dir = self.dest_base / case / 'OUTPUT' / self.config['merge']['output_subdirectory']
            if merged_dir.exists():
                self._cleanup_temp_files(merged_dir)
        
        # Also check for any incomplete state entries
        if hasattr(self, 'merge_state') and self.merge_state.merged_files:
            to_remove = []
            for state_key, info in self.merge_state.merged_files.items():
                output_file = Path(info.get('output_file', ''))
                if output_file and not output_file.exists():
                    self.logger.info(f"Removing invalid state entry for missing file: {output_file}")
                    to_remove.append(state_key)
            
            for key in to_remove:
                del self.merge_state.merged_files[key]
            
            if to_remove:
                self._save_merge_state()
    
    def _load_config(self, config_path: str) -> Dict[str, Any]:
        """Load and validate configuration from YAML file."""
        with open(config_path, 'r') as f:
            config = yaml.safe_load(f)
        
        # Validate required sections
        required_sections = ['source', 'destination', 'simulation_cases', 'sync', 'merge', 'logging']
        for section in required_sections:
            if section not in config:
                raise ValueError(f"Missing required configuration section: {section}")
        
        # Set default restart_sync configuration if not present
        if 'restart_sync' not in config:
            config['restart_sync'] = {
                'enabled': False,
                'parent': {'mode': 'last', 'file_list': []},
                'child': {'mode': 'last', 'file_list': []},
                'advanced': {
                    'parent_pattern': '{case}_d3d',
                    'child_pattern': '{case}_d3d_N02',
                    'file_extension': '',
                    'source_dir': 'RESTART',
                    'dest_dir': 'RESTART'
                }
            }
        else:
            # Ensure all restart_sync subsections exist with defaults
            restart_config = config['restart_sync']
            if 'parent' not in restart_config:
                restart_config['parent'] = {'mode': 'last', 'file_list': []}
            if 'child' not in restart_config:
                restart_config['child'] = {'mode': 'last', 'file_list': []}
            if 'advanced' not in restart_config:
                restart_config['advanced'] = {
                    'parent_pattern': '{case}_d3d',
                    'child_pattern': '{case}_d3d_N02',
                    'file_extension': '',
                    'source_dir': 'RESTART',
                    'dest_dir': 'RESTART'
                }
        
        return config
    
    def _configure_dask(self):
        """Configure dask for optimal thread-based performance."""
        # Calculate optimal chunk size based on available memory
        available_memory_gb = psutil.virtual_memory().available / (1024**3)
        chunk_memory_gb = min(2.0, available_memory_gb / self.config['merge']['max_workers'] / 2)
        
        # Fixed dask configuration without 'active' key
        dask_config = {
            'array.slicing.split_large_chunks': False,  # Changed to False to avoid splitting
            'scheduler': 'threads',
            'array.chunk-size': f'{int(chunk_memory_gb * 256)}MiB',  # Increased chunk size
            'optimization.fuse.ave-width': 4,
            'optimization.fuse.max-width': 16,
            'optimization.fuse.max-height': float('inf'),
            'optimization.fuse.max-depth-new-edges': float('inf'),
            'optimization.fuse.subgraphs': True,
            'optimization.fuse.rename-keys': True,
            'dataframe.query-planning': True,
            'distributed.worker.use-file-locking': False
        }
        
        # Set configuration
        dask.config.set(dask_config)
        
        # Set thread pool size separately
        dask.config.set(scheduler='threads', num_workers=min(self.config['merge']['max_workers'], psutil.cpu_count()))
    
    def setup_logging(self):
        """Setup comprehensive logging configuration."""
        log_config = self.config['logging']
        log_path = Path(self.config['destination']['base_path']) / log_config['file']
        log_path.parent.mkdir(parents=True, exist_ok=True)
        
        # Create formatter
        formatter = logging.Formatter(log_config['format'])
        
        # Setup file handler with rotation
        file_handler = RotatingFileHandler(
            log_path,
            maxBytes=log_config['max_size'] * 1024 * 1024,
            backupCount=log_config['backup_count']
        )
        file_handler.setFormatter(formatter)
        
        # Setup console handler (only errors to avoid interfering with rich output)
        console_handler = logging.StreamHandler()
        console_handler.setFormatter(formatter)
        console_handler.setLevel(logging.ERROR)
        
        # Configure logger
        self.logger = logging.getLogger('PALMSync')
        self.logger.setLevel(getattr(logging, log_config['level']))
        self.logger.addHandler(file_handler)
        self.logger.addHandler(console_handler)
        
        # Setup error logger
        if 'error_handling' in self.config:
            error_log_path = Path(self.config['destination']['base_path']) / self.config['error_handling']['error_log']
            error_handler = RotatingFileHandler(
                error_log_path,
                maxBytes=50 * 1024 * 1024,
                backupCount=3
            )
            error_handler.setFormatter(formatter)
            error_handler.setLevel(logging.ERROR)
            self.logger.addHandler(error_handler)
    
    def setup_paths(self):
        """Setup and validate paths."""
        source_cfg = self.config['source']
        self.source_base = Path(source_cfg['mount_base']) / source_cfg['palm_base'] / source_cfg['jobs_dir']
        
        if not self.source_base.exists():
            raise ValueError(f"Source path does not exist: {self.source_base}")
        
        self.dest_base = Path(self.config['destination']['base_path'])
        self.dest_base.mkdir(parents=True, exist_ok=True)
    
    def _load_merge_state(self) -> MergeState:
        """Load merge state from file."""
        state_file = self.dest_base / self.config['merge']['incremental']['state_file']
        if state_file.exists():
            try:
                with open(state_file, 'r') as f:
                    data = json.load(f)
                    # Convert old format to new format if necessary
                    if 'file_time_coverage' not in data:
                        data['file_time_coverage'] = {}
                    return MergeState(**data)
            except (json.JSONDecodeError, TypeError) as e:
                self.logger.warning(f"Corrupted state file, starting fresh: {e}")
        return MergeState()
    
    def _save_merge_state(self):
        """Atomically save merge state to file."""
        state_file = self.dest_base / self.config['merge']['incremental']['state_file']
        temp_file = state_file.with_suffix('.tmp')
        
        try:
            with open(temp_file, 'w') as f:
                json.dump(asdict(self.merge_state), f, indent=2)
            temp_file.replace(state_file)
        except Exception as e:
            self.logger.error(f"Failed to save merge state: {e}")
            if temp_file.exists():
                temp_file.unlink()
    
    def calculate_checksum(self, file_path: Path, chunk_size: int = 8192) -> str:
        """Calculate SHA256 checksum of a file."""
        hash_sha256 = hashlib.sha256()
        try:
            with open(file_path, "rb") as f:
                for chunk in iter(lambda: f.read(chunk_size), b""):
                    hash_sha256.update(chunk)
            return hash_sha256.hexdigest()
        except Exception as e:
            self.logger.error(f"Failed to calculate checksum for {file_path}: {e}")
            return ""
    
    def verify_file_integrity(self, file_path: Path, expected_checksum: str = None) -> bool:
        """Verify file integrity using checksum."""
        if not file_path.exists():
            return False
        
        try:
            current_checksum = self.calculate_checksum(file_path)
            if expected_checksum:
                return current_checksum == expected_checksum
            return len(current_checksum) > 0
        except Exception:
            return False
    
    def verify_netcdf_file(self, file_path: Path, validation_level: str = "basic") -> Tuple[bool, str]:
        """
        Comprehensive NetCDF file validation with multiple levels of checking.
        
        Args:
            file_path: Path to NetCDF file
            validation_level: "basic", "standard", or "comprehensive"
            
        Returns:
            Tuple of (is_valid, status_message)
        """
        try:
            # Level 1: Basic file header validation
            with xr.open_dataset(file_path, decode_times=False) as ds:
                # Check basic structure
                if not ds.dims:
                    return False, "No dimensions found"
                if not ds.data_vars:
                    return False, "No data variables found"
                
                if validation_level == "basic":
                    return True, "Basic validation passed"
                
                # Level 2: Standard validation - check coordinate integrity
                for dim_name, dim_size in ds.dims.items():
                    if dim_size <= 0:
                        return False, f"Invalid dimension size for {dim_name}: {dim_size}"
                
                # Check for required time dimension in PALM files
                if 'time' in ds.dims:
                    time_var = ds.coords.get('time', ds.data_vars.get('time'))
                    if time_var is not None:
                        try:
                            time_values = time_var.values
                            if len(time_values) == 0:
                                return False, "Empty time coordinate"
                        except Exception:
                            return False, "Corrupted time coordinate"
                
                if validation_level == "standard":
                    return True, "Standard validation passed"
                
                # Level 3: Comprehensive validation - sample data verification
                variables_checked = 0
                max_vars_to_check = min(5, len(ds.data_vars))
                
                for var_name in list(ds.data_vars)[:max_vars_to_check]:
                    try:
                        var = ds[var_name]
                        # Sample a small subset of data
                        sample_slice = {}
                        for dim in var.dims:
                            dim_size = var.sizes[dim]
                            if dim_size > 0:
                                # Sample first, middle, and last elements for larger dimensions
                                if dim_size > 3:
                                    sample_slice[dim] = [0, dim_size // 2, dim_size - 1]
                                else:
                                    sample_slice[dim] = slice(None)
                        
                        if sample_slice:
                            sample_data = var.isel(sample_slice)
                            values = sample_data.values
                            
                            # Check for common corruption patterns
                            if np.all(np.isnan(values)):
                                return False, f"Variable {var_name} contains only NaN values"
                            
                            # Check for unrealistic extreme values (basic sanity check)
                            if np.any(np.isinf(values)):
                                return False, f"Variable {var_name} contains infinite values"
                                
                        variables_checked += 1
                        
                    except Exception as e:
                        return False, f"Data corruption in variable {var_name}: {str(e)}"
                
                return True, f"Comprehensive validation passed ({variables_checked} variables checked)"
                
        except FileNotFoundError:
            return False, "File not found"
        except OSError as e:
            return False, f"File access error: {str(e)}"
        except Exception as e:
            return False, f"NetCDF validation failed: {str(e)}"
    
    def fast_netcdf_check(self, file_path: Path) -> bool:
        """
        Ultra-fast NetCDF file validation for performance-critical operations.
        Only checks if file can be opened and has basic structure.
        """
        try:
            with xr.open_dataset(file_path, decode_times=False) as ds:
                # Minimal check - just ensure file opens and has content
                return bool(ds.dims and ds.data_vars)
        except Exception:
            return False
    
    def _cleanup_temp_files(self, directory: Path):
        """Clean up temporary files from failed operations."""
        temp_patterns = ['*.tmp', '*.backup', '*.append_tmp']
        for pattern in temp_patterns:
            for temp_file in directory.glob(pattern):
                try:
                    # Check if file is old enough to be considered orphaned (> 1 hour)
                    if time.time() - temp_file.stat().st_mtime > 3600:
                        self.logger.info(f"Removing orphaned temporary file: {temp_file}")
                        temp_file.unlink()
                except Exception as e:
                    self.logger.warning(f"Failed to remove temporary file {temp_file}: {e}")
    
    def atomic_file_copy(self, source: Path, dest: Path, progress_callback=None) -> bool:
        """Perform atomic file copy with integrity verification."""
        temp_dest = dest.with_suffix(dest.suffix + '.tmp')
        
        try:
            # Calculate source checksum if verification is enabled
            source_checksum = ""
            if self.config['sync'].get('verify_integrity', False):
                source_checksum = self.calculate_checksum(source)
                if not source_checksum:
                    raise FileOperationError(f"Failed to calculate source checksum: {source}")
            
            # Copy to temporary file
            threshold = self.config['sync']['large_file_threshold'] * 1024 * 1024
            buffer_size = self.config['sync']['buffer_size'] * 1024 * 1024
            
            if source.stat().st_size > threshold:
                # Buffered copy for large files
                with open(source, 'rb') as src, open(temp_dest, 'wb') as dst:
                    copied = 0
                    while True:
                        chunk = src.read(buffer_size)
                        if not chunk:
                            break
                        dst.write(chunk)
                        copied += len(chunk)
                        if progress_callback:
                            progress_callback(len(chunk))
            else:
                # Standard copy for smaller files
                shutil.copyfile(source, temp_dest)  # Use copyfile() - copies content only, no metadata/permissions
                if progress_callback:
                    progress_callback(source.stat().st_size)
            
            # Verify integrity if enabled
            if self.config['sync'].get('verify_integrity', False) and source_checksum:
                dest_checksum = self.calculate_checksum(temp_dest)
                if dest_checksum != source_checksum:
                    raise CorruptionDetectedError(f"Checksum mismatch after copy: {source}")
            
            # Atomic move
            temp_dest.replace(dest)
            return True
            
        except Exception as e:
            if temp_dest.exists():
                temp_dest.unlink()
            self.logger.error(f"Atomic copy failed for {source}: {e}")
            return False
    
    def get_files_to_sync(self, case: str, directory: str) -> Tuple[List[FileInfo], Dict[str, str]]:
        """
        Get files that need syncing with file group filtering.
        """
        files_to_sync = []
        file_status = {}
        
        source_dir = self.source_base / case / directory
        dest_dir = self.dest_base / case / directory
        
        if not source_dir.exists():
            self.logger.warning(f"Source directory does not exist: {source_dir}")
            return files_to_sync, file_status
        
        dest_dir.mkdir(parents=True, exist_ok=True)
        
        # Determine if this is a merged files directory
        is_merged_dir = directory == 'OUTPUT' and dest_dir.name == self.config['merge']['output_subdirectory']
        verify_integrity = self.config['sync'].get('verify_integrity', True)
        
        # Walk through source directory
        for root, dirs, files in os.walk(source_dir):
            rel_root = Path(root).relative_to(source_dir)
            dest_root = dest_dir / rel_root
            
            # Create subdirectories
            for d in dirs:
                (dest_root / d).mkdir(parents=True, exist_ok=True)
            
            # Check files
            for file in files:
                source_file = Path(root) / file
                dest_file = dest_root / file
                relative_path = str(dest_file.relative_to(dest_dir))
                
                # Extract file group for OUTPUT directory files
                file_group = None
                is_child = False
                if directory == 'OUTPUT' and file.endswith('.nc'):
                    file_group, is_child = self._extract_file_group(file)
                    
                    # Check if this file group should be synced
                    if not self._should_sync_file_group(file_group, is_child):
                        file_status[relative_path] = "skipped_by_config"
                        self.logger.debug(f"Skipping {file} - file group '{file_group}' not in sync list")
                        continue
                
                # Check if file exists and is complete
                if dest_file.exists():
                    source_stat = source_file.stat()
                    dest_stat = dest_file.stat()
                    
                    # Basic size and time check
                    if (source_stat.st_size == dest_stat.st_size and 
                        source_stat.st_mtime <= dest_stat.st_mtime):
                        
                        # Apply appropriate validation strategy
                        file_valid = True
                        if verify_integrity:
                            # Use NetCDF-specific validation for .nc files
                            if dest_file.suffix.lower() == '.nc':
                                file_valid = self.fast_netcdf_check(dest_file)
                                if not file_valid:
                                    file_status[relative_path] = "exists_corrupted_netcdf"
                                else:
                                    file_status[relative_path] = "exists_complete"
                            else:
                                # Use standard integrity check for non-NetCDF files
                                file_valid = self.verify_file_integrity(dest_file)
                                if not file_valid:
                                    file_status[relative_path] = "exists_corrupted"
                                else:
                                    file_status[relative_path] = "exists_complete"
                        else:
                            # Fast mode - trust size and mtime for source files
                            file_status[relative_path] = "exists_complete"
                        
                        if file_valid:
                            continue
                    else:
                        file_status[relative_path] = "exists_incomplete"
                else:
                    file_status[relative_path] = "missing"
                
                files_to_sync.append(FileInfo(
                    source_path=source_file,
                    dest_path=dest_file,
                    size=source_file.stat().st_size,
                    mtime=source_file.stat().st_mtime,
                    status="pending",
                    file_group=file_group,
                    is_child=is_child
                ))
        
        return files_to_sync, file_status
    
    def get_restart_files_to_sync(self, case: str) -> Tuple[List[FileInfo], Dict[str, str]]:
        """
        Get RESTART files that need syncing based on configuration.
        
        Args:
            case: Simulation case name
            
        Returns:
            Tuple of (files_to_sync, file_status)
        """
        restart_config = self.config.get('restart_sync', {})
        
        # Debug logging to trace execution
        self.logger.debug(f"RESTART sync configuration: {restart_config}")
        
        if not restart_config.get('enabled', False):
            self.logger.debug("RESTART sync is disabled")
            return [], {}
        
        self.logger.info(f"Processing RESTART files for case: {case}")
        
        files_to_sync = []
        file_status = {}
        
        # Determine source and destination paths
        source_cfg = self.config['source']
        advanced_config = restart_config.get('advanced', {})
        
        # Build source path - check both JOBS/case/RESTART and tmp/case/RESTART
        restart_source_dir = None
        
        # First try tmp directory (as shown in user's example)
        tmp_path = Path(source_cfg['mount_base']) / source_cfg['palm_base'] / 'tmp' / case / advanced_config.get('source_dir', 'RESTART')
        if tmp_path.exists():
            restart_source_dir = tmp_path
            self.logger.debug(f"Found RESTART files in tmp directory: {tmp_path}")
        else:
            # Fallback to JOBS directory
            jobs_path = self.source_base / case / advanced_config.get('source_dir', 'RESTART')
            if jobs_path.exists():
                restart_source_dir = jobs_path
                self.logger.debug(f"Found RESTART files in JOBS directory: {jobs_path}")
        
        if restart_source_dir is None or not restart_source_dir.exists():
            self.logger.warning(f"RESTART source directory does not exist for {case}. Tried: {tmp_path} and {jobs_path}")
            return files_to_sync, file_status
        
        restart_dest_dir = self.dest_base / case / advanced_config.get('dest_dir', 'RESTART')
        
        # Create destination directory
        restart_dest_dir.mkdir(parents=True, exist_ok=True)
        
        # Get all restart files
        all_restart_files = list(restart_source_dir.glob('*'))
        self.logger.debug(f"Found {len(all_restart_files)} total files in RESTART directory")
        
        # Filter files based on configuration
        parent_pattern = advanced_config.get('parent_pattern', '{case}_d3d').format(case=case)
        child_pattern = advanced_config.get('child_pattern', '{case}_d3d_N02').format(case=case)
        file_ext = advanced_config.get('file_extension', '')
        
        # Separate parent and child files
        parent_files = self._filter_restart_files(all_restart_files, parent_pattern, file_ext, 'parent')
        child_files = self._filter_restart_files(all_restart_files, child_pattern, file_ext, 'child')
        
        # Process parent files based on mode
        parent_config = restart_config.get('parent', {})
        parent_mode = parent_config.get('mode', 'last')
        
        if parent_mode == 'all':
            selected_parent_files = parent_files
        elif parent_mode == 'last':
            selected_parent_files = [parent_files[-1]] if parent_files else []
        elif parent_mode == 'list':
            file_list = parent_config.get('file_list', [])
            selected_parent_files = self._filter_by_list(parent_files, file_list)
        else:
            self.logger.warning(f"Unknown parent restart mode: {parent_mode}")
            selected_parent_files = []
        
        # Process child files based on mode
        child_config = restart_config.get('child', {})
        child_mode = child_config.get('mode', 'last')
        
        if child_mode == 'all':
            selected_child_files = child_files
        elif child_mode == 'last':
            selected_child_files = [child_files[-1]] if child_files else []
        elif child_mode == 'list':
            file_list = child_config.get('file_list', [])
            selected_child_files = self._filter_by_list(child_files, file_list)
        else:
            self.logger.warning(f"Unknown child restart mode: {child_mode}")
            selected_child_files = []
        
        # Combine selected files and check sync status
        all_selected_files = selected_parent_files + selected_child_files
        
        for source_file in all_selected_files:
            dest_file = restart_dest_dir / source_file.name
            relative_path = str(source_file.name)  # Use just filename for status display
            
            # Check if file exists and is complete
            if dest_file.exists():
                source_stat = source_file.stat()
                dest_stat = dest_file.stat()
                
                # Basic size and time check
                if (source_stat.st_size == dest_stat.st_size and 
                    source_stat.st_mtime <= dest_stat.st_mtime):
                    file_status[relative_path] = "exists_complete"
                    continue
                else:
                    file_status[relative_path] = "exists_incomplete"
            else:
                file_status[relative_path] = "missing"
            
            files_to_sync.append(FileInfo(
                source_path=source_file,
                dest_path=dest_file,
                size=source_file.stat().st_size,
                mtime=source_file.stat().st_mtime,
                status="pending"
            ))
        
        # Log summary
        self.logger.info(f"RESTART sync for {case}: {len(selected_parent_files)} parent files, "
                        f"{len(selected_child_files)} child files selected, "
                        f"{len(files_to_sync)} files need syncing")
        
        return files_to_sync, file_status
    
    def _filter_restart_files(self, all_files: List[Path], pattern: str, extension: str, file_type: str) -> List[Path]:
        """
        Filter restart files based on pattern and extension.
        
        Args:
            all_files: List of all files in the directory
            pattern: File pattern to match (without extension)
            extension: File extension (can be empty)
            file_type: Type of files ('parent' or 'child') for logging
            
        Returns:
            List of filtered and sorted files
        """
        filtered_files = []
        
        # Create regex pattern for matching files
        # Pattern should match files like: pattern.000, pattern.001, etc.
        if extension:
            regex_pattern = re.compile(f"^{re.escape(pattern)}\.(\d{{3}}){re.escape(extension)}$")
        else:
            regex_pattern = re.compile(f"^{re.escape(pattern)}\.(\d{{3}})$")
        
        for file in all_files:
            match = regex_pattern.match(file.name)
            if match:
                filtered_files.append(file)
        
        # Sort by numeric suffix
        filtered_files.sort(key=lambda f: int(regex_pattern.match(f.name).group(1)))
        
        self.logger.debug(f"Found {len(filtered_files)} {file_type} restart files matching pattern '{pattern}'")
        
        return filtered_files
    
    def _filter_by_list(self, files: List[Path], file_list: List[Union[str, int]]) -> List[Path]:
        """
        Filter files based on a list of numeric suffixes.
        Enhanced to handle both string and integer inputs.
        
        Args:
            files: List of files to filter
            file_list: List of numeric suffixes to include (e.g., ['005', '011'] or [5, 11])
            
        Returns:
            List of files matching the specified suffixes
        """
        if not file_list:
            return []
        
        # Convert all file_list items to zero-padded strings for comparison
        normalized_file_list = []
        for item in file_list:
            if isinstance(item, int):
                # Convert integer to 3-digit zero-padded string
                normalized_file_list.append(f"{item:03d}")
            else:
                # Ensure string is zero-padded to 3 digits
                normalized_file_list.append(f"{int(str(item)):03d}")
        
        self.logger.debug(f"Normalized file list for filtering: {normalized_file_list}")
        
        selected_files = []
        suffix_pattern = re.compile(r'\.(\d{3})(?:\.[^.]+)?$')
        
        for file in files:
            match = suffix_pattern.search(file.name)
            if match:
                suffix = match.group(1)
                if suffix in normalized_file_list:
                    selected_files.append(file)
                    self.logger.debug(f"Selected file: {file.name} (suffix: {suffix})")
        
        self.logger.info(f"Filter by list selected {len(selected_files)} files from {len(files)} total files")
        
        return selected_files
    
    def sync_files_parallel(self, files_to_sync: List[FileInfo], case: str, directory: str):
        """Sync files with rich progress tracking."""
        if not files_to_sync:
            return
        
        total_size = sum(f.size for f in files_to_sync)
        
        with Progress(
            SpinnerColumn(),
            TextColumn("[bold blue]Syncing files..."),
            BarColumn(),
            "[progress.percentage]{task.percentage:>3.0f}%",
            "•",
            FileSizeColumn(),
            "•",
            TotalFileSizeColumn(),
            "•",
            TransferSpeedColumn(),
            "•",
            TimeRemainingColumn(),
            console=self.console
        ) as progress:
            
            task = progress.add_task(
                f"[cyan]{case}/{directory}",
                total=total_size
            )
            
            completed_bytes = 0
            max_workers = self.config['sync']['max_workers']
            batch_size = self.config['sync']['batch_size']
            
            def update_progress(bytes_copied):
                nonlocal completed_bytes
                completed_bytes += bytes_copied
                progress.update(task, completed=completed_bytes)
            
            # Process files in batches
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                for i in range(0, len(files_to_sync), batch_size):
                    if self._stop_requested:
                        break
                    
                    batch = files_to_sync[i:i + batch_size]
                    futures = {}
                    
                    for file_info in batch:
                        future = executor.submit(
                            self.atomic_file_copy,
                            file_info.source_path,
                            file_info.dest_path,
                            update_progress
                        )
                        futures[future] = file_info
                    
                    for future in as_completed(futures):
                        if self._stop_requested:
                            break
                        
                        file_info = futures[future]
                        try:
                            success = future.result()
                            if success:
                                file_info.status = "synced"
                                self.metrics['files_synced'] += 1
                                self.metrics['bytes_transferred'] += file_info.size
                                
                                # Track RESTART metrics separately
                                if directory == "RESTART":
                                    self.metrics['restart_files_synced'] = self.metrics.get('restart_files_synced', 0) + 1
                                    self.metrics['restart_bytes_transferred'] = self.metrics.get('restart_bytes_transferred', 0) + file_info.size
                                
                                self.logger.debug(f"Synced: {file_info.source_path}")
                            else:
                                file_info.status = "failed"
                                self.metrics['sync_errors'] += 1
                                self.logger.error(f"Failed to sync: {file_info.source_path}")
                        except Exception as e:
                            file_info.status = "failed"
                            self.metrics['sync_errors'] += 1
                            self.logger.error(f"Error syncing {file_info.source_path}: {e}")
    
    def get_merge_groups(self, output_dir: Path) -> Dict[str, MergeInfo]:
        """
        Group NetCDF files for merging with enhanced handling for files without time dimension.
        """
        merge_groups = {}

        pattern = re.compile(r'^(.*?)(?:\.(\d{3}))?\.nc$')
        nc_files = list(output_dir.glob('*.nc'))

        # Filter excluded patterns
        exclude_patterns = self.config['merge'].get('exclude_patterns', [])
        nc_files = [f for f in nc_files if not any(f.match(p) for p in exclude_patterns)]

        # Group files
        file_groups = {}
        for file in nc_files:
            match = pattern.match(file.name)
            if match:
                base_name = match.group(1)

                # Extract file group and child status
                file_group, is_child = self._extract_file_group(file.name)

                # Special handling for files without time dimension
                if file_group == 'topo_surf':
                    self.logger.debug(f"Skipping {file.name} - static file without time dimension")
                    continue
                
                # Check if this file group should be merged
                if not self._should_merge_file_group(file_group, is_child):
                    self.logger.debug(f"Skipping merge for {file.name} - file group '{file_group}' not in merge list")
                    continue
                
                if base_name not in file_groups:
                    file_groups[base_name] = {
                        'files': [],
                        'file_group': file_group,
                        'is_child': is_child
                    }
                file_groups[base_name]['files'].append(file)

        # Create merge info objects with file group awareness
        merged_dir = output_dir / self.config['merge']['output_subdirectory']
        merged_dir.mkdir(exist_ok=True)

        # Clean up any orphaned .tmp files from previous failed merges
        self._cleanup_temp_files(merged_dir)

        for base_name, group_info in file_groups.items():
            files = sorted(group_info['files'])
            file_group = group_info['file_group']
            is_child = group_info['is_child']

            output_file = merged_dir / f"{base_name}_merged.nc"
            total_size = sum(f.stat().st_size for f in files)

            # Simple status determination - if file exists and is valid, it's merged
            status = "pending"
            if output_file.exists():
                if self.fast_netcdf_check(output_file):
                    status = "merged"
                else:
                    status = "corrupted"

            merge_groups[base_name] = MergeInfo(
                base_name=base_name,
                input_files=files,
                output_file=output_file,
                total_size=total_size,
                status=status,
                file_group=file_group,
                is_child=is_child
            )

        return merge_groups
    
    def merge_netcdf_files_optimized(self, merge_info: MergeInfo) -> bool:
        """
        Optimized NetCDF merging using open_mfdataset for better memory management.
        This approach is similar to the original working code but with added robustness.
        """
        temp_output = merge_info.output_file.with_suffix('.tmp')
        
        # Calculate timeout based on file size - be generous for large files
        base_timeout = self.config['merge'].get('timeout_settings', {}).get('base_timeout_minutes', 30)
        timeout_per_gb = self.config['merge'].get('timeout_settings', {}).get('minutes_per_gb', 10)
        size_in_gb = merge_info.total_size / (1024**3)
        timeout_minutes = base_timeout + int(size_in_gb * timeout_per_gb)
        max_timeout = self.config['merge'].get('timeout_settings', {}).get('max_timeout_minutes', 240)
        timeout_minutes = min(timeout_minutes, max_timeout)
        
        start_time = time.time()
        
        try:
            self.logger.info(f"Merging {len(merge_info.input_files)} files for {merge_info.base_name} "
                           f"({merge_info.total_size / (1024**3):.2f} GB, timeout: {timeout_minutes}min)")
            
            # Use open_mfdataset for efficient lazy loading and automatic chunking
            # This is the key difference - let xarray handle the complexity
            ds = xr.open_mfdataset(
                merge_info.input_files,
                concat_dim='time',
                combine='nested',
                chunks={'time': 'auto'},  # Let xarray determine optimal chunks
                decode_times=False,
                parallel=True,  # Enable parallel loading
                lock=False  # Avoid file locking issues
            )
            
            # Sort by time and remove duplicates if time dimension exists
            if 'time' in ds.dims and len(ds.time) > 0:
                ds = ds.sortby('time')
                _, unique_indices = np.unique(ds['time'].values, return_index=True)
                if len(unique_indices) < len(ds.time):
                    ds = ds.isel(time=sorted(unique_indices))
                    self.logger.info(f"Removed {len(ds.time) - len(unique_indices)} duplicate timesteps")
            
            # Configure compression
            comp_config = self.config['merge']['compression']
            encoding = {}
            
            # Use moderate compression for better performance
            compression_level = min(comp_config['complevel'], 4)
            
            for var in ds.data_vars:
                encoding[var] = {
                    'zlib': comp_config['zlib'],
                    'complevel': compression_level,
                    'shuffle': comp_config.get('shuffle', True),
                    'contiguous': False
                }
            
            # Write to temporary file
            self.logger.info(f"Writing merged file for {merge_info.base_name}")
            write_start = time.time()
            
            # Use to_netcdf with compute=True to ensure proper writing
            ds.to_netcdf(
                temp_output,
                encoding=encoding,
                engine='netcdf4',
                unlimited_dims='time' if 'time' in ds.dims else None
            )
            
            # Close the dataset to free memory
            ds.close()
            
            write_time = time.time() - write_start
            self.logger.info(f"File write completed for {merge_info.base_name} in {write_time:.1f} seconds")
            
            # Verify the output file
            output_size = temp_output.stat().st_size
            self.logger.info(f"Output file size: {output_size / (1024**3):.2f} GB")
            
            if output_size < 1024:  # Less than 1KB is suspicious
                raise ValueError(f"Output file suspiciously small: {output_size} bytes")
            
            # Basic validation
            is_valid = self.fast_netcdf_check(temp_output)
            if not is_valid:
                raise CorruptionDetectedError("Merged file validation failed")
            
            # Atomic move
            with self._lock:
                if merge_info.output_file.exists():
                    merge_info.output_file.unlink()
                temp_output.rename(merge_info.output_file)
            
            elapsed_time = time.time() - start_time
            self.logger.info(f"Successfully merged {merge_info.base_name} in {elapsed_time:.1f} seconds")
            return True
            
        except Exception as e:
            elapsed_time = time.time() - start_time
            self.logger.error(f"Failed to merge {merge_info.base_name} after {elapsed_time:.1f}s: {e}")
            
            # Clean up temporary file
            if temp_output.exists():
                try:
                    temp_output.unlink()
                except:
                    pass
            
            return False
    
    def merge_case_files(self, case: str):
        """
        Merge NetCDF files with simplified processing.
        """
        output_dir = self.dest_base / case / 'OUTPUT'
        if not output_dir.exists():
            return
        
        # Get merge groups
        merge_groups = self.get_merge_groups(output_dir)
        
        if not merge_groups:
            self.console.print(f"[yellow]No NetCDF files found for case {case}[/yellow]")
            return
        
        # Display merge status
        self._display_merge_status(case, merge_groups)
        
        # Get files that need merging
        groups_to_merge = [
            info for info in merge_groups.values() 
            if info.status in ["pending", "corrupted"]
        ]
        
        already_complete = [
            info for info in merge_groups.values()
            if info.status == "merged"
        ]
        
        if already_complete:
            self.console.print(f"[green]✓ {len(already_complete)} file groups already merged[/green]")
        
        if not groups_to_merge:
            self.console.print(f"[green]✓ All files already merged for case {case}[/green]")
            return
        
        self.console.print(f"[cyan]Processing {len(groups_to_merge)} file groups[/cyan]")
        
        with Progress(
            SpinnerColumn(),
            TextColumn("[bold magenta]Merging files..."),
            BarColumn(),
            "[progress.percentage]{task.percentage:>3.0f}%",
            "•",
            TimeElapsedColumn(),
            console=self.console
        ) as progress:
            
            main_task = progress.add_task(f"[cyan]{case}", total=len(groups_to_merge))
            
            # Process merges sequentially to avoid memory issues
            # For very large files, parallel processing can cause memory exhaustion
            for merge_info in groups_to_merge:
                if self._stop_requested:
                    break
                
                success = self.merge_netcdf_files_optimized(merge_info)
                
                if success:
                    merge_info.status = "merged"
                    self.metrics['files_merged'] += 1
                    progress.console.print(f"[green]✓[/green] Merged: {merge_info.base_name}")
                else:
                    merge_info.status = "failed"
                    self.metrics['merge_errors'] += 1
                    progress.console.print(f"[red]✗[/red] Failed: {merge_info.base_name}")
                
                progress.advance(main_task)
        
        # Summary
        successful_operations = sum(1 for info in merge_groups.values() if info.status == "merged")
        failed_operations = sum(1 for info in merge_groups.values() if info.status == "failed")
        
        self.console.print(f"[green]✓ Total successful: {successful_operations}/{len(merge_groups)} file groups[/green]")
        if failed_operations > 0:
            self.console.print(f"[red]✗ Failed operations: {failed_operations} file groups[/red]")
        
        # Save state
        self._save_merge_state()
    
    def _display_sync_status(self, case: str, directory: str, file_status: Dict[str, str]):
        """Display sync status with enhanced validation feedback."""
        if not file_status:
            return
        
        status_counts = {}
        for status in file_status.values():
            status_counts[status] = status_counts.get(status, 0) + 1
        
        table = Table(title=f"Sync Status: {case}/{directory}", box=box.ROUNDED)
        table.add_column("Status", style="cyan")
        table.add_column("Count", justify="right", style="magenta")
        table.add_column("Description", style="green")
        table.add_column("Action", style="yellow")
        
        status_info = {
            "exists_complete": {
                "description": "File exists and is complete",
                "action": "[dim]Skip - already synced[/dim]"
            },
            "exists_corrupted": {
                "description": "File exists but is corrupted",
                "action": "[red]Re-sync from source[/red]"
            },
            "exists_corrupted_netcdf": {
                "description": "NetCDF file exists but has structural corruption",
                "action": "[red]Re-sync from source[/red]"
            },
            "exists_incomplete": {
                "description": "File exists but is incomplete or outdated",
                "action": "[yellow]Update from source[/yellow]"
            },
            "missing": {
                "description": "File is missing from destination",
                "action": "[blue]Sync from source[/blue]"
            },
            "skipped_by_config": {
                "description": "File group excluded by configuration",
                "action": "[dim]Skip - not in sync list[/dim]"
            }
        }
        
        for status, count in status_counts.items():
            info = status_info.get(status, {
                "description": "Unknown status",
                "action": "[dim]Unknown action[/dim]"
            })
            
            table.add_row(
                status,
                str(count),
                info["description"],
                info["action"]
            )
        
        self.console.print(table)
    
    def _display_merge_status(self, case: str, merge_groups: Dict[str, MergeInfo]):
        """Display simplified merge status."""
        table = Table(title=f"Merge Status: {case}", box=box.ROUNDED)
        table.add_column("Base Name", style="cyan")
        table.add_column("Group", style="blue")
        table.add_column("Type", style="magenta")
        table.add_column("Files", justify="right", style="magenta")
        table.add_column("Size", justify="right", style="blue")
        table.add_column("Status", style="green")
        
        for merge_info in merge_groups.values():
            size_str = f"{merge_info.total_size / (1024**3):.2f} GB"
            
            type_str = "[bold]Child[/bold]" if merge_info.is_child else "Parent"
            
            status_display = {
                "merged": "[green]✓ Merged[/green]",
                "pending": "[cyan]◯ Pending[/cyan]",
                "corrupted": "[red]✗ Corrupted[/red]",
                "failed": "[red]✗ Failed[/red]"
            }.get(merge_info.status, f"[dim]{merge_info.status}[/dim]")
            
            table.add_row(
                merge_info.base_name,
                merge_info.file_group or "unknown",
                type_str,
                str(len(merge_info.input_files)),
                size_str,
                status_display
            )
        
        self.console.print(table)
    
    def _display_restart_config(self, case: str):
        """Display current RESTART sync configuration."""
        restart_config = self.config['restart_sync']
        
        table = Table(title=f"RESTART Sync Configuration: {case}", box=box.ROUNDED)
        table.add_column("Component", style="cyan")
        table.add_column("Mode", style="magenta")
        table.add_column("Details", style="green")
        
        # Parent configuration
        parent_mode = restart_config['parent']['mode']
        parent_details = ""
        if parent_mode == 'list':
            parent_details = f"Files: {', '.join(str(f) for f in restart_config['parent']['file_list'])}"
        elif parent_mode == 'last':
            parent_details = "Latest restart file only"
        elif parent_mode == 'all':
            parent_details = "All restart files"
        
        table.add_row("Parent (d3d)", parent_mode.upper(), parent_details)
        
        # Child configuration
        child_mode = restart_config['child']['mode']
        child_details = ""
        if child_mode == 'list':
            child_details = f"Files: {', '.join(str(f) for f in restart_config['child']['file_list'])}"
        elif child_mode == 'last':
            child_details = "Latest restart file only"
        elif child_mode == 'all':
            child_details = "All restart files"
        
        table.add_row("Child (d3d_N02)", child_mode.upper(), child_details)
        
        self.console.print(table)
    
    def _display_file_group_config(self):
        """Display current file group configuration."""
        file_groups = self.config['output_file_groups']
        
        table = Table(title="OUTPUT File Group Configuration", box=box.ROUNDED)
        table.add_column("Component", style="cyan")
        table.add_column("Sync Mode", style="magenta")
        table.add_column("Merge Mode", style="blue")
        table.add_column("Details", style="green")
        
        # Parent configuration
        parent_config = file_groups['parent']
        parent_sync_details = ""
        if parent_config['sync_mode'] == 'list':
            parent_sync_details = f"Groups: {', '.join(parent_config['sync_list'])}"
        else:
            parent_sync_details = "All groups"
        
        parent_merge_details = ""
        if parent_config['merge_mode'] == 'list':
            parent_merge_details = f"Groups: {', '.join(parent_config['merge_list'])}"
        else:
            parent_merge_details = "All groups"
        
        table.add_row("Parent", parent_config['sync_mode'].upper(), parent_config['merge_mode'].upper(), 
                     f"Sync: {parent_sync_details}\nMerge: {parent_merge_details}")
        
        # Child configuration
        child_config = file_groups['child']
        child_sync_details = ""
        if child_config['sync_mode'] == 'list':
            child_sync_details = f"Groups: {', '.join(child_config['sync_list'])}"
        else:
            child_sync_details = "All groups"
        
        child_merge_details = ""
        if child_config['merge_mode'] == 'list':
            child_merge_details = f"Groups: {', '.join(child_config['merge_list'])}"
        else:
            child_merge_details = "All groups"
        
        table.add_row("Child (N02)", child_config['sync_mode'].upper(), child_config['merge_mode'].upper(), 
                     f"Sync: {child_sync_details}\nMerge: {child_merge_details}")
        
        self.console.print(table)
    
    def sync_case(self, case: str):
        """Sync all directories for a single case with comprehensive feedback."""
        self.console.print(Panel(f"[bold cyan]Syncing case: {case}[/bold cyan]", box=box.DOUBLE))
        
        # Display file group configuration if OUTPUT is in sync directories
        if 'OUTPUT' in self.config['sync_directories']:
            self._display_file_group_config()
        
        # Process standard directories
        for directory in self.config['sync_directories']:
            if self._stop_requested:
                break
            
            self.console.print(f"\n[bold]Processing directory: {directory}[/bold]")
            
            # Get files to sync and status
            files_to_sync, file_status = self.get_files_to_sync(case, directory)
            
            # Display status
            self._display_sync_status(case, directory, file_status)
            
            # Sync files if needed
            if files_to_sync:
                self.sync_files_parallel(files_to_sync, case, directory)
            else:
                self.console.print(f"[green]✓ No new files to sync for {directory}[/green]")
        
        # Process RESTART files if enabled
        restart_config = self.config.get('restart_sync', {})
        if restart_config.get('enabled', False) and not self._stop_requested:
            self.console.print(f"\n[bold]Processing RESTART files[/bold]")
            
            try:
                # Get restart files to sync
                restart_files_to_sync, restart_file_status = self.get_restart_files_to_sync(case)
                
                # Display restart sync configuration
                if restart_files_to_sync or restart_file_status:
                    self._display_restart_config(case)
                
                # Display restart sync status
                if restart_file_status:
                    self._display_sync_status(case, "RESTART", restart_file_status)
                
                # Sync restart files if needed
                if restart_files_to_sync:
                    self.sync_files_parallel(restart_files_to_sync, case, "RESTART")
                else:
                    if restart_file_status:
                        self.console.print(f"[green]✓ All RESTART files already synced[/green]")
                    else:
                        self.console.print(f"[yellow]No RESTART files found or selected based on configuration[/yellow]")
                        
            except Exception as e:
                self.logger.error(f"Error processing RESTART files for {case}: {e}")
                self.console.print(f"[red]Error processing RESTART files: {e}[/red]")
        
        # Merge files if enabled
        if (self.config['merge']['enabled'] and 
            'OUTPUT' in self.config['sync_directories']):
            self.console.print(f"\n[bold]Merging NetCDF files for {case}[/bold]")
            self.merge_case_files(case)
    
    def check_resources(self) -> bool:
        """Check if system resources are within limits."""
        resources = self.config.get('resources', {})
        
        cpu_percent = psutil.cpu_percent(interval=1)
        max_cpu = resources.get('max_cpu_percent', 100)
        if cpu_percent > max_cpu:
            self.logger.warning(f"CPU usage ({cpu_percent}%) exceeds limit ({max_cpu}%)")
            return False
        
        memory = psutil.virtual_memory()
        max_memory = resources.get('max_memory_percent', 100)
        if memory.percent > max_memory:
            self.logger.warning(f"Memory usage ({memory.percent}%) exceeds limit ({max_memory}%)")
            return False
        
        return True
    
    def run_sync(self):
        """Run the main synchronization process with comprehensive tracking."""
        start_time = time.time()
        
        # Set process priority
        if 'nice_level' in self.config.get('resources', {}):
            os.nice(self.config['resources']['nice_level'])
        
        self.console.print(Panel(
            f"[bold green]PALM Synchronization Started[/bold green]\n"
            f"Source: {self.source_base}\n"
            f"Destination: {self.dest_base}\n"
            f"Cases: {len(self.config['simulation_cases'])}",
            box=box.DOUBLE
        ))
        
        # Process each case
        for i, case in enumerate(self.config['simulation_cases'], 1):
            if self._stop_requested:
                self.console.print("[yellow]Sync interrupted by user[/yellow]")
                break
            
            self.console.print(f"\n[bold blue]Processing case {i}/{len(self.config['simulation_cases'])}[/bold blue]")
            
            if not self.check_resources():
                self.console.print("[yellow]Resource limits exceeded, pausing...[/yellow]")
                time.sleep(30)
                continue
            
            try:
                self.sync_case(case)
            except Exception as e:
                self.logger.error(f"Error syncing case {case}: {e}")
                self.console.print(f"[red]Error syncing {case}: {e}[/red]")
                if not self.config['error_handling']['continue_on_error']:
                    raise
        
        # Final state save
        self._save_merge_state()
        
        # Display final metrics
        elapsed = time.time() - start_time
        self._display_final_metrics(elapsed)
        
        # Save metrics
        if self.config['monitoring']['enabled']:
            self.save_metrics(elapsed)
    
    def _display_final_metrics(self, elapsed_time: float):
        """Display final operation metrics."""
        table = Table(title="Operation Summary", box=box.ROUNDED)
        table.add_column("Metric", style="cyan")
        table.add_column("Value", justify="right", style="magenta")
        
        table.add_row("Total Time", f"{elapsed_time:.2f} seconds")
        table.add_row("Files Synced", str(self.metrics['files_synced']))
        table.add_row("Data Transferred", f"{self.metrics['bytes_transferred'] / (1024**3):.2f} GB")
        
        # Add RESTART sync metrics if enabled
        if self.config['restart_sync']['enabled']:
            restart_files = self.metrics.get('restart_files_synced', 0)
            restart_bytes = self.metrics.get('restart_bytes_transferred', 0)
            if restart_files > 0:
                table.add_row("RESTART Files Synced", str(restart_files))
                table.add_row("RESTART Data Transferred", f"{restart_bytes / (1024**3):.2f} GB")
        
        table.add_row("Files Merged", str(self.metrics['files_merged']))
        table.add_row("Sync Errors", str(self.metrics['sync_errors']))
        table.add_row("Merge Errors", str(self.metrics['merge_errors']))
        
        if elapsed_time > 0:
            speed_mbps = (self.metrics['bytes_transferred'] / elapsed_time / 1024 / 1024)
            table.add_row("Average Speed", f"{speed_mbps:.2f} MB/s")
        
        self.console.print(table)
    
    def save_metrics(self, elapsed_time: float):
        """Save performance metrics."""
        metrics_file = self.dest_base / self.config['monitoring']['metrics_file']
        
        metrics = {
            'timestamp': datetime.now().isoformat(),
            'elapsed_time': elapsed_time,
            'files_synced': self.metrics['files_synced'],
            'bytes_transferred': self.metrics['bytes_transferred'],
            'files_merged': self.metrics['files_merged'],
            'sync_errors': self.metrics['sync_errors'],
            'merge_errors': self.metrics['merge_errors'],
            'transfer_speed_mbps': (self.metrics['bytes_transferred'] / elapsed_time / 1024 / 1024) if elapsed_time > 0 else 0
        }
        
        # Load existing metrics
        if metrics_file.exists():
            with open(metrics_file, 'r') as f:
                all_metrics = json.load(f)
        else:
            all_metrics = []
        
        all_metrics.append(metrics)
        all_metrics = all_metrics[-1000:]  # Keep last 1000 entries
        
        with open(metrics_file, 'w') as f:
            json.dump(all_metrics, f, indent=2)
    
    def run_continuous(self):
        """Run in continuous monitoring mode."""
        self.console.print("[bold green]Starting continuous monitoring mode[/bold green]")
        interval = self.config['sync']['interval']
        
        while not self._stop_requested:
            try:
                self.run_sync()
                
                if self._stop_requested:
                    break
                
                self.console.print(f"[cyan]Waiting {interval} seconds until next sync...[/cyan]")
                
                for _ in range(interval):
                    if self._stop_requested:
                        break
                    time.sleep(1)
                    
            except Exception as e:
                self.logger.error(f"Error in continuous mode: {e}")
                if not self.config['error_handling']['continue_on_error']:
                    break
                time.sleep(self.config['error_handling']['retry_delay'])
        
        self.console.print("[yellow]Continuous monitoring stopped[/yellow]")


def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(
        description='Enhanced PALM Simulation Data Synchronization Tool',
        formatter_class=argparse.RawDescriptionHelpFormatter
    )
    
    parser.add_argument(
        '-c', '--config',
        default='palm_sync_config.yaml',
        help='Path to configuration file (default: palm_sync_config.yaml)'
    )
    
    parser.add_argument(
        '--continuous',
        action='store_true',
        help='Run in continuous monitoring mode'
    )
    
    parser.add_argument(
        '--merge-only',
        action='store_true',
        help='Only perform merging operation (no sync)'
    )
    
    parser.add_argument(
        '--cases',
        nargs='+',
        help='Specific cases to sync (overrides config)'
    )
    
    parser.add_argument(
        '--verify-only',
        action='store_true',
        help='Only verify existing files without syncing'
    )
    
    args = parser.parse_args()
    
    try:
        sync_tool = PALMSyncTool(args.config)
        
        if args.cases:
            sync_tool.config['simulation_cases'] = args.cases
        
        if args.continuous:
            sync_tool.config['sync']['continuous_mode'] = True
        
        if sync_tool.config['sync']['continuous_mode']:
            sync_tool.run_continuous()
        else:
            sync_tool.run_sync()
            
    except KeyboardInterrupt:
        print("\nSync interrupted by user")
        sys.exit(0)
    except Exception as e:
        print(f"Error: {str(e)}", file=sys.stderr)
        sys.exit(1)


if __name__ == '__main__':
    main()