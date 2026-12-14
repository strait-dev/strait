package workers

import (
	"fmt"

	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

// protocolReleases is the release list the gateway answers with. It is the one
// this server was built with unless a test sets another.
func (s *workerService) protocolReleases() protocol.Releases {
	if s.releases != nil {
		return *s.releases
	}
	return protocol.Current().Protocol
}

// checkProtocolVersion says whether a worker that speaks the stated version may
// register. A worker of the previous release gets a notice to pass on. The stated
// text is not repeated in the error.
func checkProtocolVersion(releases protocol.Releases, stated string) (upgradeNotice string, err error) {
	version, err := protocol.ParseVersion(stated)
	if err != nil {
		return "", refuse(&workerv1.ErrorDetail{
			Code: workerv1.ErrorCode_ERROR_CODE_VERSION_INVALID, Field: "registration.protocol_version",
			Message: "protocol_version is missing or not major.minor; upgrade the SDK",
		})
	}
	newest := releases.Newest()
	switch releases.Support(version) {
	case protocol.SupportCurrent:
		return "", nil
	case protocol.SupportPrevious:
		return fmt.Sprintf("this worker speaks protocol %s and the server speaks %s: upgrade the SDK before the next protocol release", version, newest), nil
	case protocol.SupportServerOlder:
		return "", refuseVersion(releases, workerv1.ErrorCode_ERROR_CODE_SERVER_OLDER,
			fmt.Sprintf("this worker speaks a newer protocol than the server, which speaks %s: upgrade the server or use an older SDK", newest))
	case protocol.SupportUpgradeRequired:
	}
	return "", refuseVersion(releases, workerv1.ErrorCode_ERROR_CODE_UPGRADE_REQUIRED,
		fmt.Sprintf("this worker speaks a protocol the server no longer accepts: upgrade the SDK to one that speaks %s or later", oldestSupported(releases)))
}

func refuseVersion(releases protocol.Releases, code workerv1.ErrorCode, message string) error {
	return refuse(&workerv1.ErrorDetail{
		Code: code, Message: message, Field: "registration.protocol_version",
		MinimumVersion: oldestSupported(releases).String(), MaximumVersion: releases.Newest().String(),
	})
}

func oldestSupported(releases protocol.Releases) protocol.Version {
	supported := releases.Supported()
	if len(supported) == 0 {
		return protocol.Version{}
	}
	return supported[len(supported)-1]
}
