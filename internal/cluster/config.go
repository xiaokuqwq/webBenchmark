package cluster

// Config carries the distributed-mode command line values and the program
// cfg.Version, so this package does not read the CLI flags directly.
type Config struct {
	Version       string
	MasterListen  string
	Agent         bool
	Join          string
	MasterURL     string
	JoinToken     string
	CAFingerprint string
	CACertFile    string
	Data          string
	NodeName      string
	AdminPassword string
	MasterSAN     string
	JoinTTLMin    int
	AgentBinary   string
	TargetInput   string
	Subscribe     string
}

// cfg is set once by the exported entry points before any other dist code runs.
var cfg Config
