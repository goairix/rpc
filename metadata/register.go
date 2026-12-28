package metadata

type ServiceRegister interface {
	RegisterMetadata() ServiceRegisterMetadata
	UnsafeServiceRegister
}

type ServiceRegisterMetadata struct {
	AppName     string
	ServiceName string
	Version     string
	Env         string
	Weight      int // <= 0 时默认 100
	Tags        []string
	Properties  map[string]string // 自定义属性（如 lane、zone）
}

type UnsafeServiceRegister interface {
	mustEmbedUnimplementedServiceRegister()
}

type UnimplementedServiceRegister struct{}

func (UnimplementedServiceRegister) RegisterMetadata() ServiceRegisterMetadata {
	panic("Implement the RegisterMetadata method for the ServiceRegister interface")
}

func (UnimplementedServiceRegister) mustEmbedUnimplementedServiceRegister() {}
