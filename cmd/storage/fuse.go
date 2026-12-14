package storage

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/export/fuse"
	lfhflag "github.com/lfhy/flag"
)

// FUSEConfig is shared by mount and the new-volume config writer. It does not
// change core's storage options or the credentials of the daemon process.
type FUSEConfig struct {
	AllowOther, DefaultPermissions bool
	AllowDev                       bool
	// Kernel selects the FUSE kernel transport. "fuse" uses the standard
	// /dev/fuse module; "cpfs" uses the optional coexisting cpfs module.
	Kernel          string
	DirectIO        bool
	ReadDirPlusAuto bool
	// KernelMetadataCache requests coherent caching when mount owns the local
	// writer. The mount command checks the live core before enabling it.
	KernelMetadataCache bool
	UID, GID            int64
	umask, fmask, dmask string
	// MaxWrite is the explicit FUSE request limit. Zero lets a remote Files
	// client follow its negotiated MaxIO; local and unknown remote adapters use
	// the FUSE adapter default.
	MaxWrite int
}

// Flags binds export-specific FUSE mount, identity and permission options.
func (o *FUSEConfig) Flags(f *lfhflag.FlagSet) {
	f.BoolConfigVar(&o.AllowOther, "allow-other", "fuse", "allow_other", os.Geteuid() == 0, "允许其他用户访问挂载点；root 默认开启，普通用户默认关闭，仍检查文件权限")
	f.BoolConfigVar(&o.AllowDev, "allow-dev", "fuse", "allow_dev", false, "允许打开挂载内的设备节点；默认 nodev，只保留设备节点属性")
	f.StringConfigVar(&o.Kernel, "fuse-kernel", "fuse", "kernel", "fuse", "FUSE 内核模块：fuse 使用 /dev/fuse，cpfs 使用独立 cpfs 内核模块")
	f.BoolConfigVar(&o.DirectIO, "direct-io", "fuse", "direct_io", false, "本地挂载强制绕过内核页缓存；默认使用内核缓存和 write-through，远程始终 direct")
	f.BoolConfigVar(&o.ReadDirPlusAuto, "readdirplus-auto", "fuse", "readdirplus_auto", false, "内核按需选择目录属性；纯名字扫描更快，随后逐项stat可能增加往返，默认目录携带属性")
	f.BoolConfigVar(&o.KernelMetadataCache, "kernel-metadata-cache", "fuse", "kernel_metadata_cache", true, "本地独占且无history/writeback的cached挂载缓存元数据，由修改操作失效；关闭保留1秒TTL")
	f.BoolConfigVar(&o.DefaultPermissions, "default-permissions", "fuse", "default_permissions", true, "由内核检查 UID/GID 和文件权限")
	f.Int64ConfigVar(&o.UID, "uid", "fuse", "uid", -1, "固定挂载视图的 UID；-1 保留文件属主，新建时使用调用者")
	f.Int64ConfigVar(&o.GID, "gid", "fuse", "gid", -1, "固定挂载视图的 GID；-1 保留文件属组，新建时使用调用者或 setgid 父目录")
	f.StringConfigVar(&o.umask, "umask", "fuse", "umask", "000", "文件和目录权限掩码，八进制 000..777")
	f.StringConfigVar(&o.fmask, "fmask", "fuse", "fmask", "000", "额外的文件权限掩码，与 umask 合并")
	f.StringConfigVar(&o.dmask, "dmask", "fuse", "dmask", "000", "额外的目录权限掩码，与 umask 合并")
	f.IntConfigVar(&o.MaxWrite, "max-write", "fuse", "max_write", 0, "FUSE 单次读写协商上限；0 跟随远端 Files MaxIO，内核仍可裁剪")
}

// Options validates and constructs the FUSE adapter policy.
func (o *FUSEConfig) Options() (fuse.Options, error) {
	kernel := strings.ToLower(strings.TrimSpace(o.Kernel))
	if kernel == "" {
		kernel = "fuse"
	}
	if kernel != "fuse" && kernel != "cpfs" {
		return fuse.Options{}, fmt.Errorf("fuse-kernel 必须为 fuse 或 cpfs")
	}
	result := fuse.Options{DisablePermissions: !o.DefaultPermissions, DirectIO: o.DirectIO, ReadDirPlusAuto: o.ReadDirPlusAuto,
		Mount: gofuse.MountOptions{AllowOther: o.AllowOther, MaxWrite: o.MaxWrite, FsName: "compactfs", Name: "compactfs"}}
	if kernel == "cpfs" {
		result.Mount.DevicePath = "/dev/cpfs"
		result.Mount.FilesystemType = "cpfs"
		result.Mount.DirectMount = true
		result.Mount.DirectMountStrict = true
	}
	if o.AllowDev {
		result.Mount.Options = append(result.Mount.Options, "dev")
	} else {
		result.Mount.Options = append(result.Mount.Options, "nodev")
	}
	for _, id := range []struct {
		name   string
		value  int64
		target **uint32
	}{{"uid", o.UID, &result.UID}, {"gid", o.GID, &result.GID}} {
		if id.value < -1 || id.value >= 1<<32-1 {
			return fuse.Options{}, fmt.Errorf("%s 必须为 -1 或 0..4294967294", id.name)
		}
		if id.value >= 0 {
			value := uint32(id.value)
			*id.target = &value
		}
	}
	for _, mask := range []struct {
		name, text string
		target     *uint32
	}{{"umask", o.umask, &result.Umask}, {"fmask", o.fmask, &result.Fmask}, {"dmask", o.dmask, &result.Dmask}} {
		text := strings.TrimPrefix(mask.text, "0o")
		// Parse in base eight even for strings without a leading zero.
		if text == "" || strings.IndexFunc(text, func(r rune) bool { return r < '0' || r > '7' }) >= 0 {
			return fuse.Options{}, fmt.Errorf("%s 必须为八进制 000..777", mask.name)
		}
		value, err := strconv.ParseUint(text, 8, 32)
		if err != nil || value > 0o777 {
			return fuse.Options{}, fmt.Errorf("%s 必须为八进制 000..777", mask.name)
		}
		*mask.target = uint32(value)
	}
	return result, nil
}

// Settings returns the FUSE configuration for new-volume configuration output.
func (o *FUSEConfig) Settings() map[string]any {
	kernel := strings.ToLower(strings.TrimSpace(o.Kernel))
	if kernel == "" {
		kernel = "fuse"
	}
	return map[string]any{"uid": o.UID, "gid": o.GID, "umask": o.umask, "fmask": o.fmask, "dmask": o.dmask,
		"kernel": kernel, "allow_other": o.AllowOther, "allow_dev": o.AllowDev, "direct_io": o.DirectIO, "readdirplus_auto": o.ReadDirPlusAuto, "kernel_metadata_cache": o.KernelMetadataCache, "default_permissions": o.DefaultPermissions, "max_write": o.MaxWrite}
}
