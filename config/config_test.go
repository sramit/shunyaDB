package config

import (
	"reflect"
	"testing"
)

// Every setting in config.yaml must reach the struct: a key that doesn't match its
// mapstructure tag is silently ignored and leaves the field at zero.
func TestConfigYamlSetsEveryField(t *testing.T) {
	InitConfig() // reads ../config.yaml, the repo's default config

	v := reflect.ValueOf(ShunyaConfigs).Elem()
	for i := range v.NumField() {
		field, value := v.Type().Field(i), v.Field(i)
		if value.Kind() == reflect.Bool {
			continue // false is a valid setting
		}
		if value.IsZero() {
			t.Errorf("%s (yaml key %q) is not set by config.yaml", field.Name, field.Tag.Get("mapstructure"))
		}
	}
}
