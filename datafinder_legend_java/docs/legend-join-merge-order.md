# Legend: two uses of one qualified property merge into one join, or not, by the order their filters were attached

Found with Legend 5.6.2 (`legend-engine`, tag `legend-engine-5.6.2`), relational store, DuckDB. The
same SQL planner runs for every database, so it is not specific to DuckDB.

Status: not reported upstream. No `ToFix` test and no issue covers it (see "What Legend already says").

## Summary

A class has a to-many property that is a *qualified property with a filter in its body*, and the
mapping is milestoned. A query uses that property twice, once in a `filter` and once in a `project`.
The two uses need the same join, and Legend plans each use on its own and then merges the join trees
by **join name**. The join name is built from the filters attached to the join, **in the order they
were attached**. The filter's use attaches the property's name test first and the milestoning date
second. The projection's use attaches the date first and the name second. The two names differ only
in that order, so they do not match and the planner adds a second join.

Two things follow:

1. The SQL has two joins where one use of the property would do, with the same three conditions in a
   different order in each `ON`.
2. Whether two uses merge depends on the order in which the planner happened to attach the filters,
   not on the query's meaning. With a union mapping the second join multiplies the rows (4 rows
   become 8).

Without milestoning there is only one filter on the join, so there is no order to disagree about,
and the uses merge.

## The query

The same query is used on every model below.

```pure
spec::Order.all()
  ->filter(x|$x.productNamed('ProductName1').name == 'ProductName1')
  ->project(~['Product Name': x|$x.productNamed('ProductName1').name == 'ProductName1'])
```

`productNamed` is a qualified property of `Order`:

| Mapping | Definition |
|---|---|
| plain | `productNamed(name: String[1]) {$this.product->filter(p\|$p.name == $name)}: spec::Product[*];` |
| milestoned | `productNamed(name: String[1]) {$this.product(%2015-08-26)->filter(p\|$p.name == $name)}: spec::Product[*];` |

## Reproduction: plain mapping (one join)

```pure
###Pure
Class spec::Order
{
  id: Integer[1];
  product: spec::Product[*];
  productNamed(name: String[1]) {$this.product->filter(p|$p.name == $name)}: spec::Product[*];
}

Class spec::Product
{
  id: Integer[1];
  name: String[1];
}

###Relational
Database spec::DB
(
  Schema main
  (
    Table "OrderTable"
    (
      id INTEGER PRIMARY KEY,
      "prodFk" INTEGER
    )
    Table "ProductTable"
    (
      id INTEGER PRIMARY KEY,
      name VARCHAR(200)
    )
  )
  Join OrderProduct(main."OrderTable"."prodFk" = main."ProductTable".id)
)

###Mapping
Mapping spec::Mapping
(
  spec::Order: Relational
  {
    id: [spec::DB]main."OrderTable".id,
    product: [spec::DB]@OrderProduct
  }
  spec::Product: Relational
  {
    id: [spec::DB]main."ProductTable".id,
    name: [spec::DB]main."ProductTable".name
  }
)
```

Data:

```
main.OrderTable          main.ProductTable
id,prodFk                id,name
1,1                      1,ProductName
2,2                      2,ProductName1
                         3,ProductName3
```

Legend's SQL (one join; the outer comparison stays in the `WHERE`):

```sql
select "producttable_0".name = 'ProductName1' as "Product Name"
from main."OrderTable" as "root"
left outer join main."ProductTable" as "producttable_0"
  on ("root"."prodFk" = "producttable_0".id and "producttable_0".name = 'ProductName1')
where "producttable_0".name = 'ProductName1'
```

Result: 1 row, `true`.

## Reproduction: milestoned mapping (two joins)

The same model with a business-snapshot milestoned `Product`:

```pure
###Pure
Class spec::Order
{
  id: Integer[1];
  product: spec::Product[*];
  productNamed(name: String[1]) {$this.product(%2015-08-26)->filter(p|$p.name == $name)}: spec::Product[*];
}

Class <<temporal.businesstemporal>> spec::Product
{
  id: Integer[1];
  name: String[1];
  businessDate: StrictDate[0..1];
}

###Relational
Database spec::DB
(
  Schema main
  (
    Table "OrderTable"
    (
      id INTEGER PRIMARY KEY,
      "prodFk" INTEGER
    )
    Table "ProductTable"
    (
      milestoning(business(BUS_SNAPSHOT_DATE=snapshotDate))
      id INTEGER PRIMARY KEY,
      name VARCHAR(200),
      snapshotDate DATE
    )
  )
  Join OrderProduct(main."OrderTable"."prodFk" = main."ProductTable".id)
)

###Mapping
Mapping spec::Mapping
(
  spec::Order: Relational
  {
    id: [spec::DB]main."OrderTable".id,
    product: [spec::DB]@OrderProduct
  }
  spec::Product: Relational
  {
    id: [spec::DB]main."ProductTable".id,
    name: [spec::DB]main."ProductTable".name,
    businessDate: [spec::DB]main."ProductTable".snapshotDate
  }
)
```

(The primary key on `ProductTable` is only a Pure declaration. The DuckDB table is created without
one, so the repeated ids below load.)

Data:

```
main.OrderTable          main.ProductTable
id,prodFk                id,name,snapshotDate
1,1                      1,ProductName,2015-08-15
2,2                      2,ProductName1,2015-08-26
                         2,ProductName2,2015-10-16
                         3,ProductName3,2015-08-26
```

Legend's SQL (two joins; the three conditions of each `ON` are in a different order):

```sql
select "producttable_1".name = 'ProductName1' as "Product Name"
from main."OrderTable" as "root"
left outer join main."ProductTable" as "producttable_0"
  on ("root"."prodFk" = "producttable_0".id
      and "producttable_0".name = 'ProductName1'                 -- name first
      and "producttable_0".snapshotDate = DATE '2015-08-26')     -- then date
left outer join main."ProductTable" as "producttable_1"
  on ("root"."prodFk" = "producttable_1".id
      and "producttable_1".snapshotDate = DATE '2015-08-26'      -- date first
      and "producttable_1".name = 'ProductName1')                -- then name
where "producttable_0".name = 'ProductName1'
```

Result: 1 row, `true`. Each order has one matching product, so the extra join does not show in the
row count here. It does in the union mapping below.

### The join names Legend compares

Taken from a debug print added to `merge` (see "How the join names were read"). The long name is
shown with the filters abbreviated:

| Use | Incoming join name |
|---|---|
| plain, filter | `__iso_OrderProduct` + `equal_"ProductTable"name_ProductName1` |
| plain, projection | `__iso_OrderProduct` + `equal_"ProductTable"name_ProductName1` (same: merged) |
| milestoned, filter | `__iso___iso_OrderProduct` + `equal_"ProductTable"name_ProductName1` + `equal_"ProductTable"snapshotDate_2015-08-26` |
| milestoned, projection | `__iso___iso_OrderProduct` + `equal_"ProductTable"snapshotDate_2015-08-26` + `equal_"ProductTable"name_ProductName1` |

`merge` matches children with `eq($jtn.join.name, $childNode.join.name)`. The last two names contain
the same parts in a different order, so there is no match.

## The union mapping: the same cause, with extra rows

The suite `milestoned_union` (in `src/test/resources/milestoned_union/`) maps `Order` and `Product` as
a union of two set implementations each. The finder spec `a_step_made_by_another_call_is_another_step_with_joins_of_its_own` is built on it.
`Order` there has the extra property
`productNamed(name: String[1]) {$this.product(%2015-08-26)->filter(p|$p.name == $name)}: spec::Product[*];`.

With a union, each extra join is itself a union, so the second join doubles the rows: the query
above gives **8 rows with 2 joins** where **4 rows with 1 join** is the merged result.

## The cases

All union cases are on the `milestoned_union` model with `productNamed` added. `q` is
`$x.productNamed('ProductName1')`. "Order" is the order of the filters each use carries when the
planner merges (read from the join names); N is the name test, D is the milestoning date.

| # | Query | Order | Joins | Rows | Merged? |
|---|---|---|---|---|---|
| d | milestoned `$x.product(%2015-08-26)` in a filter (`== 'ProductName1'`) and in a project, no qualified property | D, D | 1 | 4 | yes |
| A | project `q.id` and `q.name` (no filter) | both D, N | 1 | 6 | yes |
| B | filter `q.name == 'ProductName1' && q.name == 'ProductName1'`, project `$x.id` | both N, D | 1 | 4 | yes |
| H2 | filter `q->exists(p\|$p.id == 2)`, project `q.id` | exists subquery | 1 | 4 | n/a |
| C | filter `q.name == 'ProductName1'`, project `q.id` | filter N, D; project D, N | 2 | 8 | **no** |
| D | filter `q.name == 'ProductName1'`, project `q.name` | filter N, D; project D, N | 2 | 8 | **no** |
| F | filter `q.name == 'ProductName1'`, project `q.name == 'ProductName1'` | filter N, D; project D, N | 2 | 8 | **no** |
| H1 | filter `q.id == 2`, project `q.id` | filter N, D; project D, N | 2 | 8 | **no** |
| G1 | filter `q.name == …`, project `q->filter(p\|$p.name == …)->map(p\|$p.id)->toOne()` | filter N, D; project D, N, N | 2 | 8 | **no** |
| H4 | two filters in a row, `q.name == …`, no projection of `q` | first D, N; second N, D | 2 | 8 | **no** |
| i | as C, with the date passed to the qualified property as an argument | as C | 2 | 8 | **no** |

(H4's two orders are the two merge steps in the order logged; which filter produced which was not
traced.)

Other mappings, with the same query shape and a milestoned or plain to-many property that has a
filter in its body, all one join:

| Mapping | Query | Joins | Why it merges |
|---|---|---|---|
| plain (above) | filter + project of `productNamed` | 1 | one filter on the join, no order |
| `places`: `Person.locations` (plain) with `busyLocations(min) {$this.locations->filter(l\|$l.visits >= $min)}` | filter `.place == 'Boston'`, project `.visits` | 1 | one filter on the join |
| `finance`: `Branch.accounts` (processing-temporal) with `accountsFrom(min) {$this.accounts(%2024-09-01T12:00:00)->filter(a\|$a.id >= $min)}` | filter `.name == 'Beta Inc'`, project `.id` | 1 | both uses attach the milestoning filters first and the id filter last; the name test stays in the `WHERE` |

Not tried on the simple milestoned mapping: the "project twice" (A) and "filter twice" (B) shapes.
They merged on the union mapping.

What the cases show:

- Merging fails only when two uses attach the same filters in a **different order**: the filter side
  puts the property's name test before the date, and the projection side puts the date before the
  name test.
- Writing the same condition in the projection as in the filter does not change the projection's
  order (F, G1). Extra conditions are added after the date.
- A, B and `d` merge because both uses were processed the same way. H2 avoids the join by using
  `exists`.
- No query I tried makes a projection use put its name test first.

## How the join names were read

`merge` in `core_relational/relational/pureToSQLQuery/pureToSQLQuery.pure` (about line 10637) matches
the children of a join tree node by `eq($jtn.join.name, $childNode.join.name)`. The name of an isolated
join comes from `joinName` (about line 9544): `'__iso_' + <join names> + <the filters' unique names, joined by '_'>`.
`manageIsolation` isolates a join when it carries a saved filter, and `moveFiltersOnTop` (about line
1521) renames it so it is not shared. A `->filter` on a to-many property inside a projection is saved on
the node (about line 6592). Nothing sorts the filters before the name is built.

To read the names, one line was added to `merge` in a copy of the 5.6.2 source, before
`let commonNode`:

```pure
print(if(!$context.debug, |'', | 'JOINNAMES merge: incoming child join.name=[' + $childNode.join.name + '] alias=' + $childNode.alias.name + ' ; existing children of ' + $a.node.alias.name + ' = [' + $a.node->children()->cast(@JoinTreeNode)->map(j|$j.join.name + '(' + $j.alias.name + ')')->makeString(' | ') + ']' + '\n'));
```

and the plan was generated with `PlanGenerator.generateExecutionPlanDebug`, which turns `context.debug`
on and returns the printed text. This is only for finding the cause; the SQL above is from the
unpatched jar.

## What Legend already says

`pureToSQLQuery/tests/testMergeRules.pure` shows the intent:

- `testToManyJoinTreeNodesForFilterAndProjectDoNotMerge` and the milestoned
  `testToManyJoinTreeNodesForMilestoningFilterAndProjectDoNotMerge`: a filter on a to-many property and a
  projection of it are meant to be separate joins, and merge only if their join names are equal.
- `testToManyJoinTreeNodesForInvalidUsageOfFilterAndProjectDoMergeGivingWrongResults` (`ToFix`): the
  opposite problem, where a plain to-many filter and a projection do merge and the filter's criteria
  leak into the projected rows.

So two joins for a filter and a projection of a to-many property is the designed result. What is not
designed is that the same use pair merges or not by the order of two filters. No existing test or
`ToFix` covers that.

## Why it matters

- Row counts change with a rewrite that should not matter. Putting the same condition in the
  projection as in the filter, or adding a milestoning date, can move a query from 4 rows to 8 on a
  union mapping.
- The generated SQL has two joins that carry identical conditions in a different order.

## Suggested fix (not tried)

Build the isolated join name from the filters in a canonical order, for example sorted by their
unique names, so that the same filters give the same name however they were attached. Whether the two
uses *should* then merge is a separate question, given the intent in `testMergeRules.pure`.
