package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	anchorDate textTime = "2026-12-20 00:00:00"
)

type textTime string

var (
	seedStart  = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	seedAnchor = time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
)

func seedDate(offset int64, secs int64) string {
	t := seedStart.AddDate(0, 0, int(offset))
	t = t.Add(time.Duration(secs%86400) * time.Second)
	return t.Format("2006-01-02 15:04:05")
}

func seedDateTimeAt(t time.Time) string { return t.Format("2006-01-02 15:04:05") }
func seedDateOnlyAt(t time.Time) string { return t.Format("2006-01-02") }

func seedTimestamp(i int64, salt int64) string {
	off := (i*37 + salt*11) % 1085
	if off < 0 {
		off = -off
	}
	secs := (i*97 + salt*13) % 86400
	return seedDate(off, secs)
}

func seedOldTimestamp(i int64) string {
	// 2024-01-01 through 2024-05-31 (before 2025 / 2024-06 purge boundaries)
	return seedDate((i*23)%152, (i*41)%86400)
}

func seedRecentDateTime(i int64) string {
	daysBefore := int64((i % 19) + 1)
	return seedDateTimeAt(seedAnchor.AddDate(0, 0, -int(daysBefore)))
}

func seedRecentDate(i int64) string {
	daysBefore := int64((i % 19) + 1)
	return seedDateOnlyAt(seedAnchor.AddDate(0, 0, -int(daysBefore)))
}

var seedTierCounts = map[string]map[string]int64{
	"smoke": {
		"categories": 250, "customers": 5001, "addresses": 1200, "products": 1101,
		"product_variants": 1200, "warehouses": 12, "inventory": 4800,
		"inventory_movements": 500, "carts": 1101, "cart_items": 1101,
		"coupons": 500, "orders": 1101, "order_items": 2000,
		"order_status_history": 1109, "payments": 1000, "shipments": 1000,
		"returns": 100, "return_items": 100, "reviews": 1001, "daily_sales": 800,
	},
	"reference": {
		"categories": 250, "customers": 200000, "addresses": 320000, "products": 60000,
		"product_variants": 180000, "warehouses": 12, "inventory": 360000,
		"inventory_movements": 2000000, "carts": 250000, "cart_items": 800000,
		"coupons": 500, "orders": 500000, "order_items": 1400000,
		"order_status_history": 1800000, "payments": 550000, "shipments": 480000,
		"returns": 45000, "return_items": 90000, "reviews": 220000, "daily_sales": 750000,
	},
}

var seedLoadOrder = []string{
	"categories", "customers", "addresses", "products", "product_variants",
	"warehouses", "inventory", "inventory_movements", "coupons", "carts",
	"cart_items", "orders", "order_items", "order_status_history", "payments",
	"shipments", "returns", "return_items", "reviews", "daily_sales",
}

func seedCountsForTier(tier string, refs map[string]int64) map[string]int64 {
	if tier == "reference" {
		out := map[string]int64{}
		for _, t := range seedLoadOrder {
			out[t] = refs[t]
		}
		return out
	}
	if tier == "smoke" {
		out := map[string]int64{}
		for k, v := range seedTierCounts["smoke"] {
			out[k] = v
		}
		return out
	}
	if tier == "mid" {
		out := map[string]int64{}
		smoke := seedTierCounts["smoke"]
		for _, t := range seedLoadOrder {
			n := refs[t] / 10
			if n < smoke[t] {
				n = smoke[t]
			}
			if n < 1 {
				n = 1
			}
			out[t] = n
		}
		// Keep status-history transitions for special orders.
		if out["order_status_history"] < out["orders"]+8 {
			out["order_status_history"] = out["orders"] + 8
		}
		return out
	}
	return nil
}

type SeedInfo struct {
	Tier        string            `json:"tier"`
	PRNGSeed    int               `json:"prng_seed"`
	AnchorDate  string            `json:"anchor_date"`
	Tables      map[string]int64  `json:"tables"`
	TotalRows   int64             `json:"total_rows"`
	RowidMaxID  map[string]int64  `json:"rowid_max_id"`
	TableSHA256 map[string]string `json:"table_sha256"`
	TSVSHA256   string            `json:"combined_tsv_sha256"`
}

func formatTSVValue(v any) string {
	switch x := v.(type) {
	case nil:
		return `\N`
	case string:
		x = strings.ReplaceAll(x, `\`, `\\`)
		x = strings.ReplaceAll(x, "\t", `\t`)
		x = strings.ReplaceAll(x, "\n", `\n`)
		x = strings.ReplaceAll(x, "\r", `\r`)
		return x
	case []byte:
		return formatTSVValue(string(x))
	case int:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case bool:
		if x {
			return "1"
		}
		return "0"
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	default:
		return fmt.Sprintf("%v", x)
	}
}

var rootCategoryNames = []string{"electronics", "clothing", "home", "books", "sports", "beauty", "toys", "grocery", "automotive", "garden", "office", "pets"}
var couponAnchorCodes = []string{"WELCOME10", "SAVE20", "FREESHIP", "VIP15", "SUMMER25", "BLACKFRIDAY", "CYBER30", "CLEARANCE50", "NEWYEAR15", "LOYALTY5", "BUNDLE20", "APPONLY10"}
var warehouseCodes = []string{"WH-USE", "WH-USW", "WH-UK", "WH-DE", "WH-FR", "WH-CA", "WH-AU", "WH-JP", "WH-SG", "WH-BR", "WH-IN", "WH-NL"}
var warehouseCities = [][4]string{
	{"Austin", "TX", "US", "Austin Fulfillment"}, {"Reno", "NV", "US", "Reno West"}, {"London", "", "GB", "London Hub"},
	{"Berlin", "", "DE", "Berlin Depot"}, {"Paris", "", "FR", "Paris Center"}, {"Toronto", "ON", "CA", "Toronto North"},
	{"Sydney", "NSW", "AU", "Sydney South"}, {"Tokyo", "", "JP", "Tokyo East"}, {"Singapore", "", "SG", "Singapore Hub"},
	{"Sao Paulo", "SP", "BR", "Sao Paulo West"}, {"Mumbai", "", "IN", "Mumbai Central"}, {"Amsterdam", "", "NL", "Amsterdam Port"},
}
var customerCountries = []string{"US", "CA", "GB", "DE", "AU"}
var loyaltyTiers = []string{"bronze", "silver", "gold", "platinum"}
var orderStatuses = []string{"pending", "paid", "processing", "shipped", "delivered", "cancelled", "refunded"}
var paymentStatuses = []string{"pending", "authorized", "paid", "voided", "failed", "refunded"}
var fulfillmentStatuses = []string{"unfulfilled", "partially_fulfilled", "fulfilled", "returned"}
var movementReasons = []string{"sale", "restock", "adjustment", "return", "transfer", "damage"}
var paymentProviders = []string{"stripe", "paypal", "adyen", "braintree"}
var shipmentCarriers = []string{"UPS", "FedEx", "USPS", "DHL"}
var returnStatuses = []string{"requested", "approved", "received", "refunded", "rejected"}
var returnReasons = []string{"damaged", "wrong_item", "not_as_described", "changed_mind", "late_delivery", "other"}

func anchorCustomerEmail(id int64) (string, bool) {
	switch id {
	case 1:
		return "alice@example.test", true
	case 2:
		return "bob@example.test", true
	case 3:
		return "carol@example.test", true
	case 4:
		return "dave@example.test", true
	case 5:
		return "eve@example.test", true
	case 42:
		return "frank@example.test", true
	case 1001:
		return "maya@example.test", true
	case 1002:
		return "liam@example.test", true
	case 1003:
		return "sofia@example.test", true
	case 5001:
		return "noah@example.test", true
	}
	return "", false
}

func customerEmail(id int64) string {
	if e, ok := anchorCustomerEmail(id); ok {
		return e
	}
	return fmt.Sprintf("customer%d@shop.test", id)
}

func customerForOrderID(orderID, nCustomers, nOrders int64) int64 {
	if orderID == 1 || orderID == 2 || orderID == 42 || orderID == 1001 {
		if orderID <= nCustomers {
			return orderID
		}
	}
	cycle := nCustomers
	if nOrders < 3*nCustomers {
		cycle = nOrders / 3
		if cycle < 1 {
			cycle = 1
		}
		if cycle > nCustomers {
			cycle = nCustomers
		}
	}
	if cycle < 1 {
		cycle = 1
	}
	return 1 + ((orderID - 1) % cycle)
}

func customerStatus(id int64) string {
	if _, ok := anchorCustomerEmail(id); ok {
		if id == 1003 {
			return "guest"
		}
		return "active"
	}
	if id%17 == 0 {
		return "disabled"
	}
	if id%29 == 0 {
		return "guest"
	}
	return "active"
}

func productStatus(id int64) string {
	if id == 1 || id == 42 || id == 1001 {
		return "active"
	}
	if id%17 == 0 {
		return "archived"
	}
	if id%10 == 0 {
		return "draft"
	}
	return "active"
}

func orderStatus(id int64) string {
	if id == 1 {
		return "paid"
	}
	if id == 2 {
		return "delivered"
	}
	if id == 42 {
		return "refunded"
	}
	if id == 1001 {
		return "shipped"
	}
	return orderStatuses[(id*3)%int64(len(orderStatuses))]
}

func paymentStatusForOrder(st string) string {
	switch st {
	case "paid", "shipped", "delivered":
		return "paid"
	case "refunded", "cancelled":
		return "refunded"
	case "processing":
		return "authorized"
	default:
		return "pending"
	}
}

func fulfillmentForOrder(st string) string {
	switch st {
	case "delivered":
		return "fulfilled"
	case "shipped", "processing":
		return "partially_fulfilled"
	case "refunded":
		return "returned"
	default:
		return "unfulfilled"
	}
}

func productForVariant(v, nProducts int64) int64 {
	if nProducts < 1 {
		nProducts = 1
	}
	return 1 + ((v - 1) % nProducts)
}

func categoryForProduct(p int64) int64 { return 1 + ((p - 1) % 12) }

func variantForOrderItem(itemID, nVariants int64) int64 {
	if nVariants < 1 {
		nVariants = 1
	}
	return 1 + ((itemID - 1) % nVariants)
}

func couponCode(id int64) string {
	if id >= 1 && id <= int64(len(couponAnchorCodes)) {
		return couponAnchorCodes[id-1]
	}
	return fmt.Sprintf("PROMO-%03d", id)
}

func fillSeedRow(table string, i int64, counts map[string]int64, cols []TableColumnDef, idx map[string]int, buf []any) {
	for j := range buf {
		buf[j] = nil
	}
	set := func(name string, v any) {
		if p, ok := idx[name]; ok {
			buf[p] = v
		}
	}
	nCustomers := counts["customers"]
	nAddresses := counts["addresses"]
	nProducts := counts["products"]
	nVariants := counts["product_variants"]
	nCoupons := counts["coupons"]
	nCarts := counts["carts"]
	nOrders := counts["orders"]
	nOrderItems := counts["order_items"]
	nReturns := counts["returns"]
	_, _, _, _, _ = counts["payments"], counts["shipments"], counts["return_items"], counts["reviews"], counts["categories"]
	switch table {
	case "categories":
		set("id", i)
		if i <= 12 {
			set("name", rootCategoryNames[i-1])
			set("slug", rootCategoryNames[i-1])
		} else {
			set("parent_id", int64((i-13)%12+1))
			set("name", fmt.Sprintf("Category %d", i))
			set("slug", fmt.Sprintf("cat-%d", i))
		}
		set("sort_order", int64(i%50))
		if i%19 == 0 {
			set("is_active", int64(0))
		} else {
			set("is_active", int64(1))
		}
		set("created_at", seedTimestamp(i, 1))
		set("updated_at", seedTimestamp(i, 2))
	case "customers":
		set("id", i)
		set("email", customerEmail(i))
		set("full_name", fmt.Sprintf("Customer %d", i))
		set("phone", fmt.Sprintf("+1-555-%04d", i%10000))
		set("status", customerStatus(i))
		set("loyalty_tier", loyaltyTiers[(i-1)%int64(len(loyaltyTiers))])
		set("country", customerCountries[(i-1)%int64(len(customerCountries))])
		set("marketing_opt_in", i%2)
		if i%5 != 0 {
			set("last_order_at", seedTimestamp(i, 3))
		}
		set("created_at", seedTimestamp(i, 4))
		set("updated_at", seedTimestamp(i, 5))
	case "addresses":
		anchorCity := map[int64][6]string{
			1: {"Austin", "TX", "78701", "US", "home", "1"}, 2: {"Toronto", "ON", "M5V 1A1", "CA", "home", "1"},
			3: {"London", "", "SW1A 1AA", "GB", "home", "1"}, 4: {"Beverly Hills", "CA", "90210", "US", "home", "1"},
			5: {"Austin", "TX", "78701", "US", "old", "1"}, 42: {"Berlin", "", "10115", "DE", "home", "1"},
			1001: {"Sydney", "NSW", "2000", "AU", "home", "1"},
		}
		set("id", i)
		cust := int64(1 + ((i - 1) % nCustomers))
		if a, ok := anchorCity[i]; ok {
			cust = i
			set("label", a[4])
			set("city", a[0])
			set("state", a[1])
			set("postal_code", a[2])
			set("country", a[3])
		} else {
			set("label", "home")
			a := seedAddressCity(i)
			set("city", a[0])
			set("state", a[1])
			set("postal_code", a[2])
			set("country", a[3])
		}
		set("customer_id", cust)
		set("recipient_name", fmt.Sprintf("Customer %d", cust))
		set("line1", fmt.Sprintf("%d Main Street", i))
		set("line2", "")
		set("phone", fmt.Sprintf("+1-555-%04d", i%10000))
		if i%5 == 0 {
			set("is_default", int64(1))
		} else {
			set("is_default", int64(0))
		}
		set("created_at", seedTimestamp(i, 6))
	case "products":
		set("id", i)
		set("sku", fmt.Sprintf("SKU-%06d", i))
		set("category_id", categoryForProduct(i))
		brands := []string{"Acme", "Globex", "Northwind", "Contoso", "Fabrikam"}
		set("brand", brands[(i-1)%int64(len(brands))])
		set("name", fmt.Sprintf("Product %d", i))
		set("slug", fmt.Sprintf("product-%d", i))
		set("status", productStatus(i))
		set("price_cents", int64(999+(i%5000)*100))
		set("cost_cents", int64(500+(i%2500)*60))
		set("currency", []string{"USD", "EUR", "GBP"}[i%3])
		set("weight_grams", int64(100+(i%900)))
		if i%10 == 0 {
			set("is_featured", int64(1))
		} else {
			set("is_featured", int64(0))
		}
		set("rating_avg", fmt.Sprintf("%.2f", float64((i*7)%50)/10.0))
		set("review_count", int64(i%250))
		created := seedTimestamp(i, 7)
		set("created_at", created)
		set("updated_at", seedTimestamp(i, 8))
		if productStatus(i) == "archived" {
			set("deleted_at", "2024-06-15 00:00:00")
		}
	case "product_variants":
		prod := productForVariant(i, nProducts)
		set("id", i)
		set("product_id", prod)
		set("sku", fmt.Sprintf("VAR-%06d", i))
		set("variant_name", fmt.Sprintf("Variant %d", i))
		set("option1", []string{"Small", "Medium", "Large"}[i%3])
		set("option2", []string{"Red", "Blue", "Green", "Black"}[i%4])
		set("barcode", fmt.Sprintf("BC-%06d", i))
		set("price_cents", int64(999+(prod%5000)*100))
		set("cost_cents", int64(500+(prod%2500)*60))
		set("weight_grams", int64(100+i%900))
		if i%13 == 0 {
			set("is_active", int64(0))
		} else {
			set("is_active", int64(1))
		}
		set("created_at", seedTimestamp(i, 9))
		set("updated_at", seedTimestamp(i, 10))
	case "warehouses":
		code := warehouseCodes[i-1]
		w := warehouseCities[i-1]
		set("id", i)
		set("code", code)
		set("name", w[3])
		set("city", w[0])
		set("state", w[1])
		set("country", w[2])
		set("status", "active")
		set("created_at", "2024-01-05 09:00:00")
		set("updated_at", "2026-12-01 09:00:00")
	case "inventory":
		basePairs := int64(1200 * 4)
		var v, w int64
		if i <= basePairs {
			v = (i-1)/4 + 1
			w = (i-1)%4 + 1
		} else {
			j := i - basePairs - 1
			v = 1 + j%nVariants
			w = 5 + (j/nVariants)%8
		}
		set("variant_id", v)
		set("warehouse_id", w)
		qty := int64(5 + (i % 200))
		reserved := int64(i % 5)
		reorder := int64(20 + i%20)
		if i%17 == 0 {
			qty = int64(i % 8)
			reserved = int64(i % 3)
		}
		if i%29 == 0 {
			qty = int64(10 + i%10)
			reserved = qty + int64(5+i%15)
		}
		set("quantity", qty)
		set("reserved_quantity", reserved)
		set("reorder_point", reorder)
		if i%5 == 0 {
			set("backorder_allowed", int64(1))
		} else {
			set("backorder_allowed", int64(0))
		}
		if i%11 == 0 {
			set("restock_at", seedDateTimeAt(seedAnchor.AddDate(0, 0, -3)))
		} else if i%13 == 0 {
			set("restock_at", seedDateTimeAt(seedAnchor.AddDate(0, 0, 10)))
		}
		set("updated_at", seedRecentDateTime(i))
	case "inventory_movements":
		set("id", i)
		set("variant_id", 1+((i-1)%nVariants))
		set("warehouse_id", 1+((i-1)%12))
		set("delta", int64(i%101)-50)
		set("reason", movementReasons[(i-1)%int64(len(movementReasons))])
		switch i {
		case 1:
			set("reference_type", "order")
			set("reference_id", int64(1))
		case 2:
			set("reference_type", "order")
			set("reference_id", int64(42))
		case 3:
			set("reference_type", "return")
			set("reference_id", int64(1))
		case 4:
			set("reference_type", "purchase_order")
			set("reference_id", int64(1))
		case 5:
			set("reference_type", "transfer")
			set("reference_id", int64(1))
		default:
			types := []string{"order", "return", "purchase_order", "transfer", "adjustment"}
			set("reference_type", types[i%int64(len(types))])
			if i%9 != 0 {
				set("reference_id", int64(1+((i-1)%nOrders)))
			}
		}
		set("note", fmt.Sprintf("movement %d", i))
		set("created_by", []string{"system", "admin:42", "warehouse:1", "payment:stripe"}[i%4])
		set("created_at", seedTimestamp(i, 11))
	case "carts":
		set("id", i)
		cust := int64(1 + ((i - 1) % nCustomers))
		if _, anchor := anchorCustomerEmail(i); anchor {
			cust = i
		}
		if i%7 == 0 && !(i == 1 || i == 42 || i == 1001) {
			set("customer_id", nil)
		} else {
			set("customer_id", cust)
		}
		set("session_token", fmt.Sprintf("%064x", i))
		set("currency", []string{"USD", "EUR", "GBP"}[i%3])
		statuses := []string{"open", "abandoned", "converted"}
		st := statuses[(i*2)%3]
		set("status", st)
		if i%5 == 0 {
			set("coupon_code", couponCode(1+((i-1)%nCoupons)))
		}
		ic := int64(i % 8)
		set("item_count", ic)
		sub := ic * 1500
		disc := int64(i % 300)
		set("subtotal_cents", sub)
		set("discount_cents", disc)
		set("total_cents", sub-disc)
		set("created_at", seedTimestamp(i, 12))
		upd := seedRecentDateTime(i)
		set("updated_at", upd)
		set("expires_at", seedDateTimeAt(seedAnchor.AddDate(0, 0, int(i%15)-5)))
		if st == "converted" {
			set("converted_at", upd)
		}
	case "cart_items":
		set("id", i)
		cartID := i
		q := int64(0)
		if i > nCarts {
			cartID = 1 + ((i - 1) % nCarts)
			q = (i - 1) / nCarts
		}
		variant := 1 + ((cartID - 1 + q) % nVariants)
		prod := productForVariant(variant, nProducts)
		set("cart_id", cartID)
		set("variant_id", variant)
		set("product_id", prod)
		qty := int64(1 + i%3)
		price := int64(999 + (prod%5000)*100)
		set("quantity", qty)
		set("unit_price_cents", price)
		set("line_total_cents", price*qty)
		set("created_at", seedTimestamp(i, 13))
		set("updated_at", seedTimestamp(i, 14))
	case "coupons":
		set("id", i)
		code := couponCode(i)
		set("code", code)
		set("description", fmt.Sprintf("Promotion %s", code))
		dtypes := []string{"percent", "fixed", "free_shipping"}
		dt := dtypes[(i-1)%3]
		set("discount_type", dt)
		if dt == "percent" {
			set("discount_percent", int64(5+(i%25)))
			set("discount_amount_cents", int64(0))
		} else if dt == "fixed" {
			set("discount_percent", int64(0))
			set("discount_amount_cents", int64(500+(i%20)*100))
		} else {
			set("discount_percent", int64(0))
			set("discount_amount_cents", int64(0))
		}
		set("min_order_cents", int64(1000+(i%10)*500))
		set("max_discount_cents", int64(5000+i%50*100))
		set("max_uses", int64(100+(i%100)*10))
		used := int64(i % 50)
		if i%11 == 0 {
			used = int64(100 + (i%100)*10 - 1)
		}
		set("used_count", used)
		set("per_customer_limit", int64(1+i%3))
		starts := seedDateTimeAt(seedAnchor.AddDate(0, 0, -30-int(i%60)))
		ends := seedDateTimeAt(seedAnchor.AddDate(0, 0, 30+int(i%60)))
		active := int64(1)
		if i%9 == 0 {
			ends = seedDateTimeAt(seedAnchor.AddDate(0, 0, -5))
			active = 0
		} else if i%11 == 0 {
			starts = seedDateTimeAt(seedAnchor.AddDate(0, 0, 5))
			active = 1
		}
		set("starts_at", starts)
		set("ends_at", ends)
		set("is_active", active)
		set("created_at", seedTimestamp(i, 15))
		set("updated_at", seedTimestamp(i, 16))
	case "orders":
		set("id", i)
		set("order_number", fmt.Sprintf("ORD-%06d", i))
		cust := customerForOrderID(i, nCustomers, nOrders)
		set("customer_id", cust)
		addr := int64(1 + ((i - 1) % nAddresses))
		if i <= nAddresses {
			addr = i
		}
		set("shipping_address_id", addr)
		set("billing_address_id", addr)
		if i%5 != 0 {
			cid := 1 + ((i - 1) % nCoupons)
			set("coupon_id", cid)
			set("coupon_code", couponCode(cid))
		}
		st := orderStatus(i)
		set("status", st)
		set("payment_status", paymentStatusForOrder(st))
		set("fulfillment_status", fulfillmentForOrder(st))
		set("currency", []string{"USD", "EUR", "GBP"}[i%3])
		ic := int64(1 + i%4)
		sub := ic * int64(1500+(i%100)*100)
		disc := int64(i % 500)
		tax := (sub - disc) * 8 / 100
		ship := int64(499)
		total := sub - disc + tax + ship
		set("item_count", ic)
		set("subtotal_cents", sub)
		set("discount_cents", disc)
		set("tax_cents", tax)
		set("shipping_cents", ship)
		set("grand_total_cents", total)
		placed := seedTimestamp(i, 17)
		if i%10 == 0 {
			placed = seedRecentDateTime(i)
		}
		set("placed_at", placed)
		if st == "paid" || st == "processing" || st == "shipped" || st == "delivered" || st == "refunded" {
			set("paid_at", seedTimestamp(i, 18))
		}
		if st == "shipped" || st == "delivered" || st == "refunded" {
			set("shipped_at", seedTimestamp(i, 19))
		}
		if st == "delivered" || st == "refunded" {
			set("delivered_at", seedRecentDateTime(i))
		}
		if st == "cancelled" {
			set("cancelled_at", seedOldTimestamp(i))
		}
		set("created_at", placed)
		set("updated_at", seedTimestamp(i, 20))
	case "order_items":
		set("id", i)
		orderID := int64(1 + ((i - 1) % nOrders))
		variant := variantForOrderItem(i, nVariants)
		prod := productForVariant(variant, nProducts)
		set("order_id", orderID)
		set("product_id", prod)
		set("variant_id", variant)
		set("sku", fmt.Sprintf("VAR-%06d", variant))
		set("product_name", fmt.Sprintf("Product %d", prod))
		qty := int64(1 + i%3)
		price := int64(999 + (prod%5000)*100)
		disc := int64((i % 200))
		tax := (price - disc) * 8 / 100
		set("quantity", qty)
		set("unit_price_cents", price)
		set("discount_cents", disc)
		set("tax_cents", tax)
		set("line_total_cents", price*qty-disc+tax)
		set("created_at", seedTimestamp(i, 21))
	case "order_status_history":
		set("id", i)
		baseCount := nOrders
		var orderID int64
		var fromSt, toSt string
		if i <= baseCount {
			orderID = i
			fromSt = ""
			toSt = orderStatus(orderID)
		} else {
			extra := i - baseCount - 1
			special := []int64{1, 2, 42, 1001}
			if extra < 8 {
				orderID = special[extra/2]
				if extra%2 == 0 {
					fromSt = orderStatus(orderID)
					toSt = "processing"
				} else {
					fromSt = "processing"
					toSt = "shipped"
				}
			} else {
				j := extra - 8
				orderID = 1 + (j % nOrders)
				fromSt = "shipped"
				toSt = "delivered"
			}
		}
		set("order_id", orderID)
		set("from_status", fromSt)
		set("to_status", toSt)
		set("changed_by", []string{"system", "admin:42", "warehouse:1", "payment:stripe"}[i%4])
		set("note", fmt.Sprintf("transition %d", i))
		set("created_at", seedTimestamp(i, 22))
	case "payments":
		set("id", i)
		orderID := int64(1 + ((i - 1) % nOrders))
		cust := customerForOrderID(orderID, nCustomers, nOrders)
		provider := paymentProviders[(i-1)%int64(len(paymentProviders))]
		set("order_id", orderID)
		set("customer_id", cust)
		set("provider", provider)
		set("provider_ref", fmt.Sprintf("%s_%07d", provider, i))
		set("amount_cents", int64(1500+(i%100)*100))
		set("currency", []string{"USD", "EUR", "GBP"}[i%3])
		statuses := []string{"captured", "failed", "pending", "refunded", "authorized"}
		ps := statuses[i%5]
		set("status", ps)
		set("method", []string{"card", "paypal", "apple_pay", "gift_card"}[i%4])
		switch i % 4 {
		case 0:
			set("card_last4", "4242")
		case 1:
			set("card_last4", "1111")
		case 2:
			set("card_last4", "0005")
		default:
			set("card_last4", "")
		}
		if ps == "failed" {
			set("failure_code", "card_declined")
		}
		set("attempt", int64(1+(i/nOrders)%3))
		if ps != "pending" {
			set("processed_at", seedTimestamp(i, 23))
		}
		set("created_at", seedTimestamp(i, 24))
	case "shipments":
		set("id", i)
		orderID := int64(1 + ((i - 1) % nOrders))
		set("order_id", orderID)
		set("warehouse_id", 1+((i-1)%12))
		set("carrier", shipmentCarriers[(i-1)%int64(len(shipmentCarriers))])
		if i%5 == 0 {
			set("service_level", "express")
		} else {
			set("service_level", "standard")
		}
		if i%50 == 0 {
			set("tracking_number", "")
		} else {
			set("tracking_number", fmt.Sprintf("TRK-%06d", i))
		}
		statuses := []string{"label_created", "in_transit", "delivered", "exception", "out_for_delivery"}
		ss := statuses[i%5]
		set("status", ss)
		set("weight_grams", int64(200+i%4000))
		set("cost_cents", int64(499+i%2000))
		if ss == "in_transit" || ss == "delivered" || ss == "exception" || ss == "out_for_delivery" {
			set("shipped_at", seedTimestamp(i, 25))
		}
		estBase := seedAnchor.AddDate(0, 0, -int(i%40))
		set("estimated_delivery_date", seedDateOnlyAt(estBase))
		if ss == "delivered" {
			if i%7 == 0 {
				set("delivered_at", seedDateTimeAt(estBase.AddDate(0, 0, 3)))
			} else {
				set("delivered_at", seedDateTimeAt(estBase.AddDate(0, 0, -1)))
			}
		}
		set("created_at", seedTimestamp(i, 26))
		set("updated_at", seedTimestamp(i, 27))
	case "returns":
		set("id", i)
		var orderID, cust int64
		switch i {
		case 1:
			orderID, cust = 1, 1
		case 2:
			orderID, cust = 2, 2
		case 42:
			orderID, cust = 42, 42
		default:
			orderID = int64(1 + ((i - 1) % nOrders))
			cust = customerForOrderID(orderID, nCustomers, nOrders)
		}
		set("order_id", orderID)
		set("customer_id", cust)
		set("return_number", fmt.Sprintf("RET-%06d", i))
		rs := returnStatuses[i%int64(len(returnStatuses))]
		if i == 42 {
			rs = "refunded"
		}
		set("status", rs)
		set("reason", returnReasons[i%int64(len(returnReasons))])
		amt := int64(500 + (i%50)*100)
		set("refund_amount_cents", amt)
		req := seedTimestamp(i, 28)
		set("requested_at", req)
		if rs == "approved" || rs == "received" || rs == "refunded" {
			set("approved_at", seedTimestamp(i, 29))
		}
		if rs == "received" || rs == "refunded" {
			set("received_at", seedTimestamp(i, 30))
		}
		if rs == "refunded" {
			day := int64(14 + (i % 6))
			set("refunded_at", seedDateTimeAt(seedAnchor.AddDate(0, 0, -int(20-day))))
		}
		set("created_at", req)
		set("updated_at", seedTimestamp(i, 31))
	case "return_items":
		set("id", i)
		returnID := int64(1 + ((i - 1) % nReturns))
		// Map early return items to documented anchor return IDs 1 and 42.
		if i == 1 {
			returnID = 1
		} else if i == 2 {
			returnID = 42
		}
		orderID := int64(1 + ((returnID - 1) % nOrders))
		if returnID == 1 {
			orderID = 1
		} else if returnID == 42 {
			orderID = 42
		}
		itemID := int64(1 + ((i - 1) % nOrderItems))
		variant := variantForOrderItem(itemID, nVariants)
		set("return_id", returnID)
		set("order_id", orderID)
		set("order_item_id", itemID)
		set("variant_id", variant)
		set("quantity", int64(1+i%2))
		set("refund_amount_cents", int64(500+(i%50)*100))
		set("item_condition", []string{"unopened", "opened", "damaged", "worn"}[i%4])
		set("restocked", i%2)
		set("created_at", seedTimestamp(i, 32))
	case "reviews":
		set("id", i)
		prod := int64(1 + ((i - 1) % nProducts))
		set("product_id", prod)
		if i%3 == 0 {
			set("variant_id", variantForOrderItem(i, nVariants))
		}
		set("customer_id", 1+((i-1)%nCustomers))
		if i%4 == 0 {
			set("order_id", 1+((i-1)%nOrders))
		}
		set("rating", int64(1+i%5))
		set("title", fmt.Sprintf("Review %d", i))
		set("body", fmt.Sprintf("Review body %d", i))
		rs := []string{"approved", "pending", "rejected"}[(i*3)%3]
		if i == 1 || i == 42 || i == 1001 {
			rs = "approved"
		}
		set("status", rs)
		set("is_verified_purchase", i%2)
		set("helpful_count", int64(i%100))
		if rs == "rejected" && i%2 == 0 {
			set("created_at", seedOldTimestamp(i))
		} else {
			set("created_at", seedTimestamp(i, 33))
		}
		set("updated_at", seedTimestamp(i, 34))
	case "daily_sales":
		oldCount := counts["daily_sales"] / 10
		var product int64
		var date string
		if i <= oldCount {
			j := i - 1
			const oldDays = 152
			dayIdx := j % oldDays
			product = 1 + ((j / oldDays) % nProducts)
			date = seedDateOnlyAt(seedStart.AddDate(0, 0, int(dayIdx)))
		} else {
			rem := i - oldCount
			recentRows := counts["daily_sales"] - oldCount
			if recentRows > 6*nProducts {
				if rem <= 6*nProducts {
					product = 1 + (rem-1)%nProducts
					daysAgo := (rem - 1) / nProducts
					date = seedDateOnlyAt(seedAnchor.AddDate(0, 0, -int(daysAgo+1)))
				} else {
					extra := rem - 6*nProducts
					product = 1 + ((extra / 13) % nProducts)
					slot := extra % 13
					date = seedDateOnlyAt(seedAnchor.AddDate(0, 0, -int(7+slot)))
				}
			} else {
				rp := recentRows / 6
				if rp < 1 {
					rp = 1
				}
				if rem <= 6*rp {
					product = 1 + (rem-1)%rp
					daysAgo := (rem - 1) / rp
					date = seedDateOnlyAt(seedAnchor.AddDate(0, 0, -int(daysAgo+1)))
				} else {
					product = rp + (rem - 6*rp)
					date = seedDateOnlyAt(seedAnchor.AddDate(0, 0, -6))
				}
			}
		}
		set("sales_date", date)
		set("product_id", product)
		set("category_id", categoryForProduct(product))
		oc := int64(1 + i%20)
		units := oc * int64(1+i%3)
		gross := units * int64(999+(product%5000)*100)
		set("orders_count", oc)
		set("units_sold", units)
		set("gross_revenue_cents", gross)
		set("discount_cents", int64(i%1000))
		set("refund_cents", int64(0))
		set("updated_at", "2026-12-20 01:00:00")
	}
	for j, c := range cols {
		if buf[j] == nil && !c.Nullable {
			buf[j] = genericSeedValue(c, table, i)
		}
	}
}

func deductionZero(v int64) int64 { return v }

func genericSeedValue(c TableColumnDef, table string, i int64) any {
	base := strings.ToUpper(c.Type)
	if p := strings.IndexByte(base, '('); p >= 0 {
		base = base[:p]
	}
	switch base {
	case "TINYINT", "SMALLINT", "INT", "INTEGER", "MEDIUMINT", "BIGINT":
		return int64(i % 1000)
	case "DECIMAL", "NUMERIC", "FLOAT", "DOUBLE":
		return "1.00"
	case "DATE":
		return seedDateOnlyAt(seedAnchor.AddDate(0, 0, -int(i%30)))
	case "DATETIME", "TIMESTAMP":
		return seedTimestamp(i, 40)
	default:
		return "x"
	}
}

func seedAddressCity(i int64) [4]string {
	cities := [][4]string{
		{"Chicago", "IL", "60601", "US"}, {"Vancouver", "BC", "V6B 1A1", "CA"}, {"Manchester", "", "M1 1AE", "GB"},
		{"Munich", "", "80331", "DE"}, {"Melbourne", "VIC", "3000", "AU"}, {"Austin", "TX", "78701", "US"},
		{"Toronto", "ON", "M5V 1A1", "CA"}, {"London", "", "SW1A 1AA", "GB"},
	}
	return cities[(i-1)%int64(len(cities))]
}

func seedCityFor(i int64) string { return seedAddressCity(i)[0] }

func generateSeed(mdPath, outDir, tier string) (*Manifest, *SeedInfo, error) {
	data, err := os.ReadFile(mdPath)
	if err != nil {
		return nil, nil, err
	}
	man, err := buildManifest(mdPath, data)
	if err != nil {
		return nil, nil, err
	}
	counts := seedCountsForTier(tier, man.ReferenceCounts)
	if counts == nil {
		return nil, nil, fmt.Errorf("unknown seed tier %q", tier)
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return nil, nil, err
	}
	tablesByName := map[string]TableSchema{}
	for _, t := range man.Tables {
		tablesByName[t.Name] = t
	}
	info := &SeedInfo{
		Tier:        tier,
		PRNGSeed:    man.PRNGSeed,
		AnchorDate:  man.AnchorDate,
		Tables:      map[string]int64{},
		RowidMaxID:  map[string]int64{},
		TableSHA256: map[string]string{},
	}
	combined := sha256.New()
	for _, table := range seedLoadOrder {
		ts, ok := tablesByName[table]
		if !ok {
			return nil, nil, fmt.Errorf("schema missing table %s", table)
		}
		count := counts[table]
		if count < 1 {
			count = 1
		}
		info.Tables[table] = count
		info.TotalRows += count
		idx := map[string]int{}
		for j, c := range ts.Columns {
			idx[c.Name] = j
		}
		path := filepath.Join(outDir, table+".tsv")
		f, err := os.Create(path)
		if err != nil {
			return nil, nil, err
		}
		w := bufio.NewWriterSize(f, 1<<20)
		tableHash := sha256.New()
		buf := make([]any, len(ts.Columns))
		for i := int64(1); i <= count; i++ {
			fillSeedRow(table, i, counts, ts.Columns, idx, buf)
			fullTSV := true
			for _, c := range ts.Columns {
				if !c.Nullable {
					// NOT NULL fields are always populated above.
					_ = fullTSV
				}
			}
			for j, v := range buf {
				if j > 0 {
					_ = w.WriteByte('\t')
				}
				field := formatTSVValue(v)
				_, _ = w.WriteString(field)
				tableHash.Write([]byte(field))
				tableHash.Write([]byte{'\t'})
				combined.Write([]byte(field))
				combined.Write([]byte{'\t'})
			}
			_ = w.WriteByte('\n')
			combined.Write([]byte{'\n'})
			if _, ok := idx["id"]; ok {
				info.RowidMaxID[table] = i
			}
		}
		if err := w.Flush(); err != nil {
			f.Close()
			return nil, nil, err
		}
		if err := f.Close(); err != nil {
			return nil, nil, err
		}
		info.TableSHA256[table] = hex.EncodeToString(tableHash.Sum(nil))
	}
	info.TSVSHA256 = hex.EncodeToString(combined.Sum(nil))
	b, _ := json.MarshalIndent(info, "", "  ")
	b = append(b, '\n')
	if err := os.WriteFile(filepath.Join(outDir, "seed_info.json"), b, 0o644); err != nil {
		return nil, nil, err
	}
	// Keep the manifest's tier count summary alongside the TSV bundle.
	return man, info, nil
}

func sortedTableNames(m map[string]int64) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
