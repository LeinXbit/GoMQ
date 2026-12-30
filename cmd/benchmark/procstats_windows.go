//go:build windows

package main

import (
	"syscall"
	"unsafe"
)

type procSnapshot struct {
	CPUUserSeconds   float64
	CPUSystemSeconds float64
	RSSBytes         uint64
	DiskWriteBytes   uint64
	DiskWriteOps     uint64
}

type filetime struct {
	LowDateTime  uint32
	HighDateTime uint32
}

type ioCounters struct {
	ReadOperationCount  uint64
	WriteOperationCount uint64
	OtherOperationCount uint64
	ReadTransferCount   uint64
	WriteTransferCount  uint64
	OtherTransferCount  uint64
}

type processMemoryCounters struct {
	CB                         uint32
	PageFaultCount             uint32
	PeakWorkingSetSize         uintptr
	WorkingSetSize             uintptr
	QuotaPeakPagedPoolUsage    uintptr
	QuotaPagedPoolUsage        uintptr
	QuotaPeakNonPagedPoolUsage uintptr
	QuotaNonPagedPoolUsage     uintptr
	PagefileUsage              uintptr
	PeakPagefileUsage          uintptr
	PrivateUsage               uintptr
}

var (
	kernel32                 = syscall.NewLazyDLL("kernel32.dll")
	psapi                    = syscall.NewLazyDLL("psapi.dll")
	procGetCurrentProcess    = kernel32.NewProc("GetCurrentProcess")
	procGetProcessTimes      = kernel32.NewProc("GetProcessTimes")
	procGetProcessIoCounters = kernel32.NewProc("GetProcessIoCounters")
	procGetProcessMemoryInfo = psapi.NewProc("GetProcessMemoryInfo")
)

func filetimeSeconds(ft filetime) float64 {
	return float64((uint64(ft.HighDateTime)<<32)|uint64(ft.LowDateTime)) / 1e7
}

func takeProcSnapshot() procSnapshot {
	var snap procSnapshot
	h, _, _ := procGetCurrentProcess.Call()

	var creation, exit, kernelTime, userTime filetime
	if r, _, _ := procGetProcessTimes.Call(h,
		uintptr(unsafe.Pointer(&creation)),
		uintptr(unsafe.Pointer(&exit)),
		uintptr(unsafe.Pointer(&kernelTime)),
		uintptr(unsafe.Pointer(&userTime)),
	); r != 0 {
		snap.CPUSystemSeconds = filetimeSeconds(kernelTime)
		snap.CPUUserSeconds = filetimeSeconds(userTime)
	}

	var io ioCounters
	if r, _, _ := procGetProcessIoCounters.Call(h, uintptr(unsafe.Pointer(&io))); r != 0 {
		snap.DiskWriteBytes = io.WriteTransferCount
		snap.DiskWriteOps = io.WriteOperationCount
	}

	pmc := processMemoryCounters{CB: uint32(unsafe.Sizeof(processMemoryCounters{}))}
	if r, _, _ := procGetProcessMemoryInfo.Call(h, uintptr(unsafe.Pointer(&pmc)), uintptr(pmc.CB)); r != 0 {
		snap.RSSBytes = uint64(pmc.WorkingSetSize)
	}
	return snap
}
