// Copyright 2024 Man Group Operations Limited
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <cstddef>
#include <version>

#include "sparrow/config/config.hpp"
#include "sparrow/layout/map_value.hpp"
#include "sparrow/layout/nested_value_types.hpp"

namespace sparrow
{
    class map_array;

    /**
     * @brief Mutable reference to one element of a \ref map_array.
     *
     * Reads expose the referenced map; assigning a \ref map_value replaces its entries. The keys
     * of the array and of the assigned map must be strictly increasing.
     *
     * The proxy tracks an array position. Borrowed map views, iterators and mapped references
     * obtained from it are invalidated when the array rebuilds its entries.
     */
    class SPARROW_API map_reference
    {
    public:

        using array_type = map_array;
        using value_type = map_value;
        using key_type = map_value::key_type;
        using mapped_reference = map_value::const_mapped_reference;
        using size_type = std::size_t;
        using const_iterator = map_value::const_iterator;
        using const_reverse_iterator = map_value::const_reverser_iterator;

        /**
         * @brief Constructs a reference to the element at the given index.
         */
        map_reference(array_type* array, size_type index)
            : p_array(array)
            , m_index(index)
        {
        }

        map_reference(const map_reference&) = default;
        map_reference(map_reference&&) noexcept = default;
        ~map_reference() = default;

        /**
         * @brief Replaces the entries of the referenced element with the entries of \p value.
         *
         * @throws std::logic_error if the array has a non-zero Arrow offset.
         * @throws std::invalid_argument if the array keys are not sorted or if the assigned keys
         *         are not strictly increasing.
         */
        map_reference& operator=(const map_value& value);

        /// Replaces the referenced element with the element referenced by \p rhs.
        map_reference& operator=(const map_reference& rhs)
        {
            if (p_array != rhs.p_array || m_index != rhs.m_index)
            {
                operator=(static_cast<map_value>(rhs));
            }
            return *this;
        }

        /// Replaces the referenced element with the element referenced by \p rhs.
        map_reference& operator=(map_reference&& rhs)
        {
            return operator=(static_cast<const map_reference&>(rhs));
        }

        /// Returns a borrowed view of the current map at this position.
        operator map_value() const
        {
            return view();
        }

        [[nodiscard]] size_type size() const noexcept
        {
            return view().size();
        }

        [[nodiscard]] bool empty() const noexcept
        {
            return view().empty();
        }

        [[nodiscard]] mapped_reference at(const key_type& key) const
        {
            return view().at(key);
        }

        [[nodiscard]] mapped_reference operator[](const key_type& key) const
        {
            return view()[key];
        }

        [[nodiscard]] bool contains(const key_type& key) const
        {
            return view().contains(key);
        }

        [[nodiscard]] const_iterator find(const key_type& key) const
        {
            return view().find(key);
        }

        [[nodiscard]] const_iterator begin() const
        {
            return view().begin();
        }

        [[nodiscard]] const_iterator cbegin() const
        {
            return view().cbegin();
        }

        [[nodiscard]] const_iterator end() const
        {
            return view().end();
        }

        [[nodiscard]] const_iterator cend() const
        {
            return view().cend();
        }

        [[nodiscard]] const_reverse_iterator rbegin() const
        {
            return view().rbegin();
        }

        [[nodiscard]] const_reverse_iterator crbegin() const
        {
            return view().crbegin();
        }

        [[nodiscard]] const_reverse_iterator rend() const
        {
            return view().rend();
        }

        [[nodiscard]] const_reverse_iterator crend() const
        {
            return view().crend();
        }

        [[nodiscard]] bool operator==(const map_value& rhs) const
        {
            return view() == rhs;
        }

        [[nodiscard]] bool operator==(const map_reference& rhs) const
        {
            return view() == rhs.view();
        }

    private:

        [[nodiscard]] const map_value& view() const;

        array_type* p_array = nullptr;
        size_type m_index = 0;
        mutable map_value m_value;
    };
}

#if defined(__cpp_lib_format)

template <>
struct std::formatter<sparrow::map_reference> : std::formatter<sparrow::map_value>
{
    auto format(const sparrow::map_reference& reference, std::format_context& ctx) const
        -> decltype(ctx.out())
    {
        return std::formatter<sparrow::map_value>::format(static_cast<sparrow::map_value>(reference), ctx);
    }
};

#endif
