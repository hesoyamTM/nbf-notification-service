package psql

type Config struct {
	Host         string `yaml:"host"`
	Port         int    `yaml:"port"`
	User         string `yaml:"user"`
	Password     string `yaml:"password"`
	Database     string `yaml:"database"`
	MigrationDir string `yaml:"migration_dir" env-default:"./migrations"`
}
