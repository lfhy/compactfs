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

// FUSE policy is shared by mount and the new-volume config writer. It does not
// change core's storage options or the credentials of the daemon process.
type fuseConfig struct {
	allowOther, defaultPermissions bool
	uid, gid                       int64
	umask, fmask, dmask            string
	maxWrite                       int
}

func (o *fuseConfig) flags(f *lfhflag.FlagSet) {
	f.BoolConfigVar(&o.allowOther, "allow-other", "fuse", "allow_other", os.Geteuid() == 0, "允许其他用户访问挂载点；root 默认开启，普通用户默认关闭，仍检查文件权限")
	f.BoolConfigVar(&o.defaultPermissions, "default-permissions", "fuse", "default_permissions", true, "由内核检查 UID/GID 和文件权限")
	f.Int64ConfigVar(&o.uid, "uid", "fuse", "uid", -1, "固定挂载视图的 UID；-1 保留文件属主，新建时使用调用者")
	f.Int64ConfigVar(&o.gid, "gid", "fuse", "gid", -1, "固定挂载视图的 GID；-1 保留文件属组，新建时使用调用者或 setgid 父目录")
	f.StringConfigVar(&o.umask, "umask", "fuse", "umask", "000", "文件和目录权限掩码，八进制 000..777")
	f.StringConfigVar(&o.fmask, "fmask", "fuse", "fmask", "000", "额外的文件权限掩码，与 umask 合并")
	f.StringConfigVar(&o.dmask, "dmask", "fuse", "dmask", "000", "额外的目录权限掩码，与 umask 合并")
	f.IntConfigVar(&o.maxWrite, "max-write", "fuse", "max_write", 1<<20, "FUSE 单次读写协商上限")
}

func (o *fuseConfig) options() (fuse.Options, error) {
	result := fuse.Options{DisablePermissions: !o.defaultPermissions,
		Mount: gofuse.MountOptions{AllowOther: o.allowOther, MaxWrite: o.maxWrite, FsName: "compactfs", Name: "compactfs"}}
	for _, id := range []struct {
		name   string
		value  int64
		target **uint32
	}{{"uid", o.uid, &result.UID}, {"gid", o.gid, &result.GID}} {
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

func (o *fuseConfig) settings() map[string]any {
	return map[string]any{"uid": o.uid, "gid": o.gid, "umask": o.umask, "fmask": o.fmask, "dmask": o.dmask,
		"allow_other": o.allowOther, "default_permissions": o.defaultPermissions, "max_write": o.maxWrite}
}
