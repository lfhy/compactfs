# SPDX-License-Identifier: MIT
ifndef SPDK_ROOT_DIR
$(error Set SPDK_ROOT_DIR to an already built SPDK tree)
endif
SPDK_ROOT_DIR := $(abspath $(SPDK_ROOT_DIR))
include $(SPDK_ROOT_DIR)/mk/spdk.common.mk
include $(SPDK_ROOT_DIR)/mk/spdk.modules.mk
APP = $(abspath ../../bin/compactfs-spdk)
C_SRCS := sidecar.c
SPDK_LIB_LIST = $(ALL_MODULES_LIST) event event_bdev
include $(SPDK_ROOT_DIR)/mk/spdk.app.mk
