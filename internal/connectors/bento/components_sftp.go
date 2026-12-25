//go:build bento && bento_sftp

package bento

import _ "github.com/warpstreamlabs/bento/public/components/sftp"

func init() { registerComponent("sftp") }
