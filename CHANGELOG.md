# Changelog

## [1.0.1](https://github.com/gordlea/f02mqtt/compare/v1.0.0...v1.0.1) (2026-12-21)


### Bug Fixes

* close the Sub-GHz app before shutdown so the Flipper doesn't crash ([#9](https://github.com/gordlea/f02mqtt/issues/9)) ([d2dc77b](https://github.com/gordlea/f02mqtt/commit/d2dc77b433fb1615d13b265b5afa94085c4053fd))

## [1.0.0](https://github.com/gordlea/f02mqtt/compare/v0.1.0...v1.0.0) (2026-12-18)


### Features

* add Flipper Zero Sub-GHz to MQTT bridge and Home Assistant add-on ([43cf08d](https://github.com/gordlea/f02mqtt/commit/43cf08d38d518728c6b1c16a664eb18ab1fcb126))
* can define multiple devices from one flipper ([75e3e54](https://github.com/gordlea/f02mqtt/commit/75e3e548e9c15dbc24f7949089937d7bf560bd6d))
* optional periodic memory usage logging ([0292196](https://github.com/gordlea/f02mqtt/commit/02921969757052737b01373857e5b072026ba8dc))


### Bug Fixes

* make edge add-on versions sortable so Home Assistant offers updates ([2f77caf](https://github.com/gordlea/f02mqtt/commit/2f77caf57a0f51373ff02ebf739395e745727b04))
* start the add-on with brokers other than Mosquitto ([1bf4ef9](https://github.com/gordlea/f02mqtt/commit/1bf4ef99f7786e88ba30055161498bcab46f8c62))
* use bashio's app.* name for the ingress port ([00f5ae7](https://github.com/gordlea/f02mqtt/commit/00f5ae77f852ec8c119e65e53a8c0fa6cc8b4d2f))
* use more secure defaults for web frontend ([8afac78](https://github.com/gordlea/f02mqtt/commit/8afac78580b7915e20de7bab2a7734f14ceda8c6))


### Performance Improvements

* single-threaded runtime, lazy TLS setup, slimmer dependencies ([913d917](https://github.com/gordlea/f02mqtt/commit/913d9173eff8472597d505c7d3417d427b98a8ce))


### Miscellaneous Chores

* set release version ([7d33131](https://github.com/gordlea/f02mqtt/commit/7d33131395d5161c833d79cbd920c9ae8feeef8e))
