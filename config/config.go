package config

type ServerConfig struct {
	ServiceAddr           string
	OtelCollectorEndpoint string // OTEL collector 地址
	ServiceReflection     bool   // 是否开启服务反射功能(debug调试使用)
	EtcdConfig            EtcdConfig
}

type EtcdConfig struct {
	Endpoints   []string
	DialTimeout int
	Namespace   string
}
